//! Oracle AI Database–backed [`RootFilesystem`].
//!
//! IronOraClaw's durable storage plane. One schema (see `oracle/sql.rs`) holds
//! every entry, record, index declaration, event log, sequence counter and
//! ordered projection the Reborn stores write through the mount catalog, plus
//! an Oracle AI Vector Search side table that ranks embeddings with
//! `VECTOR_DISTANCE(..., COSINE)`.
//!
//! Behavioral parity with [`PostgresRootFilesystem`](crate::PostgresRootFilesystem)
//! is the contract: CAS versions, directory semantics, ordered keyset pages,
//! event append/tail, per-path sequences, and multi-key transactions all
//! surface the same results and error variants. Oracle-specific notes:
//!
//! - The `oracle` crate (ODPI-C) is synchronous: every call runs inside
//!   `tokio::task::spawn_blocking` on a connection checked out from an
//!   [`OracleConnectionPool`].
//! - Oracle stores `''` as `NULL`. Bodies and payloads read `NULL` back as
//!   empty bytes, and empty-string predicates are expressed through
//!   `JSON_EXISTS` instead of `=`.
//! - Paths compare in byte order: every pooled session runs with
//!   `NLS_COMP=BINARY` / `NLS_SORT=BINARY`, the equivalent of PostgreSQL's
//!   `COLLATE "C"` path columns.
// arch-exempt: large_file, the Oracle RootFilesystem keeps the async trait surface in one file while blocking bodies live in oracle/ops.rs, plan #5274

mod filter;
mod ops;
mod sql;

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use ironclaw_host_api::path::VirtualPath;
use oracle::Connection;

use crate::backend::{EventRecord, StorageTxn};
use crate::db::{direct_children, is_not_found, not_found, page_offset_to_i64};
use crate::root::validate_atomic_subtree_entries;
use crate::vector::{cosine_similarity, decode_embedding_blob};
use crate::{
    AtomicSubtreeEntry, BackendCapabilities, Capability, CasExpectation, DirEntry, Entry, FileStat,
    FileType, FilesystemError, FilesystemOperation, Filter, IndexKey, IndexKind, IndexName,
    IndexSpec, IndexValue, OrderedPage, Page, RecordVersion, RootFilesystem, SeqNo, SortDirection,
    TxnCapability, VersionedEntry,
};
use ops::{ENTRY_COLUMNS, path_range};
use sql::{Param, Vc, bind_refs, ora_error, ora_infrastructure_error, query_opt};

/// Connection settings for an Oracle AI Database.
///
/// `connect_string` is anything ODPI-C accepts: an Easy Connect string
/// (`host:port/service`, e.g. `localhost:1521/FREEPDB1` for the Oracle AI
/// Database Free container), a TNS alias, or an Autonomous Database DSN.
#[derive(Clone)]
pub struct OracleConnectConfig {
    pub username: String,
    pub password: String,
    pub connect_string: String,
    /// Maximum pooled sessions. Defaults to 4 when zero.
    pub max_connections: u32,
}

impl std::fmt::Debug for OracleConnectConfig {
    /// Never renders the password.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OracleConnectConfig")
            .field("username", &self.username)
            .field("connect_string", &self.connect_string)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

/// An opened Oracle session pool, as a type this workspace owns (the Oracle
/// counterpart of [`PostgresConnectionPool`](crate::PostgresConnectionPool)).
#[derive(Clone)]
pub struct OracleConnectionPool {
    pool: Arc<oracle::pool::Pool>,
}

impl std::fmt::Debug for OracleConnectionPool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OracleConnectionPool")
            .finish_non_exhaustive()
    }
}

impl OracleConnectionPool {
    /// Open a session pool. Blocks a worker thread for the handshake.
    pub async fn connect(config: OracleConnectConfig) -> Result<Self, FilesystemError> {
        tokio::task::spawn_blocking(move || {
            let max = if config.max_connections == 0 {
                4
            } else {
                config.max_connections
            };
            let pool = oracle::pool::PoolBuilder::new(
                config.username,
                config.password,
                config.connect_string,
            )
            .min_connections(1)
            .max_connections(max)
            .connection_increment(1)
            .get_mode(oracle::pool::GetMode::TimedWait(Duration::from_secs(30)))
            .build()
            .map_err(|error| ora_infrastructure_error(FilesystemOperation::Connect, error))?;
            Ok(Self {
                pool: Arc::new(pool),
            })
        })
        .await
        .map_err(|error| ora_infrastructure_error(FilesystemOperation::Connect, error))?
    }

    /// Check out a session prepared for byte-order path comparison.
    fn get(&self) -> Result<Connection, FilesystemError> {
        let conn = self
            .pool
            .get()
            .map_err(|error| ora_infrastructure_error(FilesystemOperation::Connect, error))?;
        if conn.is_new_connection() {
            sql::prepare_session(&conn)
                .map_err(|error| ora_infrastructure_error(FilesystemOperation::Connect, error))?;
        }
        Ok(conn)
    }

    /// The underlying session pool, for the one other crate that runs its own
    /// SQL against the same schema (the Oracle trigger repository, ADR 0003).
    /// Sharing it keeps one deployment at one pool.
    pub fn shared_pool(&self) -> Arc<oracle::pool::Pool> {
        Arc::clone(&self.pool)
    }
}

/// Oracle AI Database–backed [`RootFilesystem`].
pub struct OracleRootFilesystem {
    pool: OracleConnectionPool,
    /// Whether the database supports the `VECTOR` type (23ai+). Decided by the
    /// schema bootstrap; `false` until [`Self::run_migrations`] runs.
    vectors: std::sync::atomic::AtomicBool,
    projection_specs: StdMutex<HashMap<(String, IndexName), IndexSpec>>,
}

impl std::fmt::Debug for OracleRootFilesystem {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OracleRootFilesystem")
            .field("vector_search", &self.vector_search_enabled())
            .finish_non_exhaustive()
    }
}

impl OracleRootFilesystem {
    pub fn new(pool: OracleConnectionPool) -> Self {
        Self {
            pool,
            vectors: std::sync::atomic::AtomicBool::new(false),
            projection_specs: StdMutex::new(HashMap::new()),
        }
    }

    pub fn pool(&self) -> &OracleConnectionPool {
        &self.pool
    }

    /// Create the schema if absent. Idempotent across processes.
    pub async fn run_migrations(&self) -> Result<(), FilesystemError> {
        let pool = self.pool.clone();
        let vectors = tokio::task::spawn_blocking(move || {
            let conn = pool.get()?;
            sql::apply_schema(&conn)
                .map_err(|error| ora_infrastructure_error(FilesystemOperation::CreateDirAll, error))
        })
        .await
        .map_err(|error| ora_infrastructure_error(FilesystemOperation::CreateDirAll, error))??;
        self.vectors
            .store(vectors, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Whether embeddings are ranked natively with Oracle AI Vector Search.
    pub fn vector_search_enabled(&self) -> bool {
        self.vectors.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Run `body` on a pooled session inside one transaction: commit on `Ok`,
    /// roll back on `Err`.
    async fn run<T, F>(
        &self,
        path: &VirtualPath,
        operation: FilesystemOperation,
        body: F,
    ) -> Result<T, FilesystemError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, FilesystemError> + Send + 'static,
    {
        let pool = self.pool.clone();
        let error_path = path.clone();
        tokio::task::spawn_blocking(move || {
            let conn = pool.get()?;
            match body(&conn) {
                Ok(value) => {
                    conn.commit()
                        .map_err(|error| ora_error(&error_path, operation, error))?;
                    Ok(value)
                }
                Err(error) => {
                    // silent-ok: the operation's own error is the one reported;
                    // a failed rollback leaves the session for the pool to reset.
                    let _ = conn.rollback();
                    Err(error)
                }
            }
        })
        .await
        .map_err(|error| FilesystemError::Backend {
            path: path.clone(),
            operation,
            reason: format!("oracle worker task failed: {error}"),
        })?
    }

    fn vectors_flag(&self) -> bool {
        self.vector_search_enabled()
    }

    async fn query_entries(
        &self,
        path: &VirtualPath,
        sql: String,
        params: Vec<Param>,
    ) -> Result<Vec<VersionedEntry>, FilesystemError> {
        let fallback = path.clone();
        self.run(path, FilesystemOperation::Query, move |conn| {
            let op = FilesystemOperation::Query;
            let refs = bind_refs(&params);
            let mut out = Vec::new();
            for row in conn
                .query(&sql, &refs)
                .map_err(|error| ora_error(&fallback, op, error))?
            {
                let row = row.map_err(|error| ora_error(&fallback, op, error))?;
                out.push(ops::row_to_entry(&row, &fallback, op)?);
            }
            Ok(out)
        })
        .await
    }

    /// Ranked full-text search. Candidates (any term present as a whole token)
    /// are selected in SQL with `REGEXP_LIKE`; ranking uses the shared
    /// term-coverage score, tie-broken by path.
    async fn fts_ranked_query(
        &self,
        path: &VirtualPath,
        key: &IndexKey,
        query: &str,
        limit: u32,
    ) -> Result<Vec<VersionedEntry>, FilesystemError> {
        let terms = crate::index::plain_fts_terms(query);
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        let (lower, upper) = path_range(path);
        let mut params = vec![
            Param::Text(Vc::new(path.as_str())),
            Param::Text(lower),
            Param::Text(upper),
        ];
        let mut predicate = String::new();
        filter::fts_any_term_predicate(key, &terms, &mut predicate, &mut params);
        let sql = format!(
            "SELECT {ENTRY_COLUMNS} FROM root_filesystem_entries \
             WHERE is_dir = 0 AND (path = :1 OR (path >= :2 AND path < :3)) AND {predicate}"
        );
        let candidates = self.query_entries(path, sql, params).await?;
        let mut ranked: Vec<(usize, VersionedEntry)> = candidates
            .into_iter()
            .filter_map(|candidate| {
                let Some(IndexValue::Text(text)) = candidate.entry.indexed.get(key) else {
                    return None;
                };
                let score = filter::fts_term_coverage(text, &terms);
                (score > 0).then_some((score, candidate))
            })
            .collect();
        ranked.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.path.as_str().cmp(b.1.path.as_str()))
        });
        ranked.truncate(limit.min(Page::MAX_LIMIT) as usize);
        Ok(ranked.into_iter().map(|(_, entry)| entry).collect())
    }

    /// Nearest-neighbour search. With Oracle AI Vector Search the ranking is
    /// `ORDER BY VECTOR_DISTANCE(embedding, :query, COSINE)` over the vector
    /// side table; on releases without the `VECTOR` type it falls back to the
    /// same brute-force cosine ranking the other SQL backends use.
    async fn vector_nearest_query(
        &self,
        path: &VirtualPath,
        key: &IndexKey,
        embedding: &[f32],
        limit: u32,
    ) -> Result<Vec<VersionedEntry>, FilesystemError> {
        let norm: f32 = embedding.iter().map(|v| v * v).sum();
        if embedding.is_empty() || !(norm.is_finite() && norm > 0.0) || limit == 0 {
            return Ok(Vec::new());
        }
        let ranked_paths: Vec<VirtualPath> = if self.vectors_flag() {
            let literal = filter::vector_literal(embedding);
            let key_bind = Vc::new(key.as_str());
            let dims = embedding.len() as i64;
            let path_bind = Vc::new(path.as_str());
            let (lower, upper) = path_range(path);
            let limit = i64::from(limit.min(Page::MAX_LIMIT));
            let fallback = path.clone();
            self.run(path, FilesystemOperation::Query, move |conn| {
                let op = FilesystemOperation::Query;
                let rows = conn
                    .query(
                        "SELECT v.path FROM root_filesystem_vectors v \
                         JOIN root_filesystem_entries e ON e.path = v.path \
                         WHERE v.index_key = :1 AND v.dims = :2 AND e.is_dir = 0 \
                           AND (v.path = :3 OR (v.path >= :4 AND v.path < :5)) \
                         ORDER BY VECTOR_DISTANCE(v.embedding, TO_VECTOR(:6, *, FLOAT32), COSINE), \
                                  v.path \
                         FETCH FIRST :7 ROWS ONLY",
                        &[
                            &key_bind,
                            &dims,
                            &path_bind,
                            &lower,
                            &upper,
                            &sql::Clob(&literal),
                            &limit,
                        ],
                    )
                    .map_err(|error| ora_error(&fallback, op, error))?;
                let mut out = Vec::new();
                for row in rows {
                    let row = row.map_err(|error| ora_error(&fallback, op, error))?;
                    let raw: String = row
                        .get(0)
                        .map_err(|error| ora_error(&fallback, op, error))?;
                    out.push(VirtualPath::new(raw)?);
                }
                Ok(out)
            })
            .await?
        } else {
            let (lower, upper) = path_range(path);
            let sql = format!(
                "SELECT {ENTRY_COLUMNS} FROM root_filesystem_entries \
                 WHERE is_dir = 0 AND (path = :1 OR (path >= :2 AND path < :3))"
            );
            let params = vec![
                Param::Text(Vc::new(path.as_str())),
                Param::Text(lower),
                Param::Text(upper),
            ];
            let mut scored: Vec<(f32, VirtualPath)> = self
                .query_entries(path, sql, params)
                .await?
                .into_iter()
                .filter_map(|candidate| {
                    let Some(IndexValue::Bytes(bytes)) = candidate.entry.indexed.get(key) else {
                        return None;
                    };
                    let vector = decode_embedding_blob(bytes)?;
                    let score = cosine_similarity(embedding, &vector)?;
                    Some((score, candidate.path))
                })
                .collect();
            scored.sort_by(|a, b| {
                b.0.partial_cmp(&a.0)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.1.as_str().cmp(b.1.as_str()))
            });
            scored.truncate(limit as usize);
            scored.into_iter().map(|(_, path)| path).collect()
        };
        let mut out = Vec::with_capacity(ranked_paths.len());
        for ranked in ranked_paths {
            // A candidate deleted between ranking and materialization is
            // skipped rather than failing the search (parity with Postgres).
            if let Some(entry) = self.get(&ranked).await? {
                out.push(entry);
            }
        }
        Ok(out)
    }
}

fn projection_cache_error(path: &VirtualPath) -> FilesystemError {
    FilesystemError::Backend {
        path: path.clone(),
        operation: FilesystemOperation::EnsureIndex,
        reason: "projection index cache mutex poisoned".to_string(),
    }
}

fn index_kind_str(kind: &IndexKind) -> String {
    match kind {
        IndexKind::Exact => "exact".to_string(),
        IndexKind::Prefix => "prefix".to_string(),
        IndexKind::Fts => "fts".to_string(),
        IndexKind::Vector { dim } => format!("vector:{dim}"),
    }
}

fn spec_mismatch(path: &VirtualPath, spec: &IndexSpec) -> FilesystemError {
    FilesystemError::IndexConflict {
        path: path.clone(),
        name: spec.name.clone(),
        reason: crate::IndexConflictReason::SpecMismatch,
    }
}

#[async_trait]
impl RootFilesystem for OracleRootFilesystem {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities::sql_typical()
            .with(Capability::Events)
            .with(Capability::IndexFts)
            .with(Capability::IndexVector)
            .with_txn(TxnCapability::MultiKey)
    }

    async fn put(
        &self,
        path: &VirtualPath,
        entry: Entry,
        cas: CasExpectation,
    ) -> Result<RecordVersion, FilesystemError> {
        let target = path.clone();
        let vectors = self.vectors_flag();
        self.run(path, FilesystemOperation::WriteFile, move |conn| {
            ops::put(conn, &target, entry, cas, vectors)
        })
        .await
    }

    async fn get(&self, path: &VirtualPath) -> Result<Option<VersionedEntry>, FilesystemError> {
        let target = path.clone();
        self.run(path, FilesystemOperation::ReadFile, move |conn| {
            ops::get(conn, &target)
        })
        .await
    }

    async fn create_subtree_atomic(
        &self,
        prefix: &VirtualPath,
        entries: Vec<AtomicSubtreeEntry>,
    ) -> Result<Vec<RecordVersion>, FilesystemError> {
        validate_atomic_subtree_entries(prefix, &entries)?;
        let target = prefix.clone();
        let vectors = self.vectors_flag();
        self.run(
            prefix,
            FilesystemOperation::CreateSubtreeAtomic,
            move |conn| ops::create_subtree(conn, &target, entries, vectors),
        )
        .await
    }

    async fn ensure_index(
        &self,
        path: &VirtualPath,
        spec: &IndexSpec,
    ) -> Result<(), FilesystemError> {
        if spec.keys.is_empty() {
            return Err(FilesystemError::IndexConflict {
                path: path.clone(),
                name: spec.name.clone(),
                reason: crate::IndexConflictReason::EmptyKeys,
            });
        }
        match &spec.kind {
            IndexKind::Fts if spec.keys.len() != 1 => return Err(spec_mismatch(path, spec)),
            IndexKind::Vector { dim } if *dim == 0 => return Err(spec_mismatch(path, spec)),
            IndexKind::Exact | IndexKind::Prefix
                if spec.keys.len() > crate::index::MAX_ORDERED_INDEX_KEYS =>
            {
                return Err(FilesystemError::Unsupported {
                    path: path.clone(),
                    operation: FilesystemOperation::EnsureIndex,
                });
            }
            _ => {}
        }
        let shared_projection = matches!(spec.kind, IndexKind::Exact | IndexKind::Prefix);
        let cache_key = (path.as_str().to_string(), spec.name.clone());
        if shared_projection {
            let cache = self
                .projection_specs
                .lock()
                .map_err(|_| projection_cache_error(path))?;
            if let Some(existing) = cache.get(&cache_key) {
                return if existing == spec {
                    Ok(())
                } else {
                    Err(spec_mismatch(path, spec))
                };
            }
        }
        let keys: Vec<String> = spec.keys.iter().map(|k| k.as_str().to_string()).collect();
        let keys_json =
            serde_json::to_string(&keys).map_err(|_| FilesystemError::SerializeIndexed {
                path: path.clone(),
                operation: FilesystemOperation::EnsureIndex,
            })?;
        let kind = index_kind_str(&spec.kind);
        let target = path.clone();
        let name = spec.name.as_str().to_string();
        let requested_keys = keys.clone();
        let requested_kind = kind.clone();
        let stored = self
            .run(path, FilesystemOperation::EnsureIndex, move |conn| {
                let op = FilesystemOperation::EnsureIndex;
                let binds = (
                    Vc::new(target.as_str()),
                    Vc::new(name),
                    Vc::new(keys_json),
                    Vc::new(kind),
                );
                // Race-idempotent declaration: insert-or-ignore, then read back
                // and compare, so concurrent declarers of one spec both succeed.
                match conn.execute(
                    "INSERT INTO root_filesystem_index_specs (prefix, name, keys, kind) \
                     VALUES (:1, :2, :3, :4)",
                    &[&binds.0, &binds.1, &binds.2, &binds.3],
                ) {
                    Ok(_) => {}
                    Err(error) if sql::is_unique_violation(&error) => {}
                    Err(error) => return Err(ora_error(&target, op, error)),
                }
                let row = query_opt(
                    conn,
                    "SELECT keys, kind FROM root_filesystem_index_specs \
                     WHERE prefix = :1 AND name = :2",
                    &[&binds.0, &binds.1],
                )
                .map_err(|error| ora_error(&target, op, error))?;
                row.map(|row| {
                    let keys: String = row.get(0).map_err(|e| ora_error(&target, op, e))?;
                    let kind: String = row.get(1).map_err(|e| ora_error(&target, op, e))?;
                    Ok((keys, kind))
                })
                .transpose()
            })
            .await?;
        let Some((stored_keys, stored_kind)) = stored else {
            return Err(FilesystemError::IndexSpecMissingAfterUpsert {
                path: path.clone(),
                name: spec.name.clone(),
            });
        };
        let stored_keys: Vec<String> = serde_json::from_str(&stored_keys).map_err(|_| {
            FilesystemError::DeserializeIndexed {
                path: path.clone(),
                operation: FilesystemOperation::EnsureIndex,
            }
        })?;
        if stored_keys != requested_keys || stored_kind != requested_kind {
            return Err(spec_mismatch(path, spec));
        }
        if shared_projection {
            self.projection_specs
                .lock()
                .map_err(|_| projection_cache_error(path))?
                .insert(cache_key, spec.clone());
        }
        Ok(())
    }

    async fn query(
        &self,
        path: &VirtualPath,
        filter: &Filter,
        page: Page,
    ) -> Result<Vec<VersionedEntry>, FilesystemError> {
        if let Filter::VectorNearest {
            key,
            embedding,
            limit,
        } = filter
        {
            return self
                .vector_nearest_query(path, key, embedding, *limit)
                .await;
        }
        if let Filter::FtsRanked { key, query, limit } = filter {
            return self.fts_ranked_query(path, key, query, *limit).await;
        }
        let (lower, upper) = path_range(path);
        let mut params = vec![
            Param::Text(Vc::new(path.as_str())),
            Param::Text(lower),
            Param::Text(upper),
        ];
        let mut conditions = String::new();
        filter::translate_filter(path, filter, &mut conditions, &mut params)?;
        let offset = page_offset_to_i64(path, page.offset)?;
        params.push(Param::Int(offset));
        let offset_n = params.len();
        params.push(Param::Int(i64::from(page.limit.min(Page::MAX_LIMIT))));
        let limit_n = params.len();
        let sql = format!(
            "SELECT {ENTRY_COLUMNS} FROM root_filesystem_entries \
             WHERE is_dir = 0 AND (path = :1 OR (path >= :2 AND path < :3)) AND {conditions} \
             ORDER BY path OFFSET :{offset_n} ROWS FETCH NEXT :{limit_n} ROWS ONLY"
        );
        self.query_entries(path, sql, params).await
    }

    async fn query_ordered(
        &self,
        path: &VirtualPath,
        filter: &Filter,
        page: &OrderedPage,
    ) -> Result<Vec<VersionedEntry>, FilesystemError> {
        let unsupported = || FilesystemError::Unsupported {
            path: path.clone(),
            operation: FilesystemOperation::Query,
        };
        // Resolve the spec against `path` and every ancestor, most specific
        // first; `/shared` keeps precedence over every path-derived candidate.
        let mut candidates: Vec<String> = crate::index::ancestor_prefixes(path.as_str())
            .into_iter()
            .map(str::to_string)
            .collect();
        candidates.push("/shared".to_string());
        let index_name = page.index.as_str().to_string();
        let target = path.clone();
        let spec_row = self
            .run(path, FilesystemOperation::Query, move |conn| {
                let op = FilesystemOperation::Query;
                let placeholders: Vec<String> = (2..=candidates.len() + 1)
                    .map(|n| format!(":{n}"))
                    .collect();
                let sql = format!(
                    "SELECT keys, kind FROM root_filesystem_index_specs \
                     WHERE name = :1 AND prefix IN ({}) \
                     ORDER BY CASE WHEN prefix = '/shared' THEN 0 ELSE 1 END, LENGTH(prefix) DESC \
                     FETCH FIRST 1 ROWS ONLY",
                    placeholders.join(", ")
                );
                let mut params = vec![Param::Text(Vc::new(index_name))];
                params.extend(candidates.into_iter().map(|c| Param::Text(Vc(c))));
                let row = query_opt(conn, &sql, &bind_refs(&params))
                    .map_err(|error| ora_error(&target, op, error))?;
                row.map(|row| {
                    let keys: String = row.get(0).map_err(|e| ora_error(&target, op, e))?;
                    let kind: String = row.get(1).map_err(|e| ora_error(&target, op, e))?;
                    Ok((keys, kind))
                })
                .transpose()
            })
            .await?;
        let Some((keys_raw, kind_raw)) = spec_row else {
            return Err(unsupported());
        };
        let kind = match kind_raw.as_str() {
            "exact" => IndexKind::Exact,
            "prefix" => IndexKind::Prefix,
            _ => return Err(unsupported()),
        };
        let keys = serde_json::from_str::<Vec<String>>(&keys_raw)
            .map_err(|_| FilesystemError::DeserializeIndexed {
                path: path.clone(),
                operation: FilesystemOperation::Query,
            })?
            .into_iter()
            .map(IndexKey::new)
            .collect::<Result<Vec<_>, _>>()?;
        let spec = IndexSpec::new(page.index.clone(), keys, kind);
        let Some(prefix_values) = crate::index::ordered_query_prefix_values(&spec, filter, page)
        else {
            return Err(unsupported());
        };
        let sort_position = prefix_values.len();
        let tie_position = sort_position.saturating_add(1);
        if tie_position >= crate::index::MAX_ORDERED_INDEX_KEYS {
            return Err(unsupported());
        }
        let (lower, upper) = path_range(path);
        let mut params = vec![
            Param::Text(Vc::new(page.index.as_str())),
            Param::Text(Vc::new(path.as_str())),
            Param::Text(lower),
            Param::Text(upper),
        ];
        let mut sql = String::from(
            "SELECT entry.path, entry.contents, entry.content_type, entry.kind, \
                    entry.indexed, entry.version \
             FROM root_filesystem_ordered_index_rows ordered \
             JOIN root_filesystem_entries entry ON entry.path = ordered.path \
             WHERE ordered.index_name = :1 \
               AND (ordered.path = :2 OR (ordered.path >= :3 AND ordered.path < :4))",
        );
        let encode = |value: &IndexValue| {
            if matches!(value, IndexValue::Bytes(_)) {
                return Err(unsupported());
            }
            Ok(Param::Text(Vc(filter::encode_ordered_value(value))))
        };
        for (position, value) in prefix_values.iter().enumerate() {
            params.push(encode(value)?);
            sql.push_str(&format!(" AND ordered.k{position} = :{}", params.len()));
        }
        let expression = format!("ordered.k{sort_position}");
        let tie = format!("ordered.k{tie_position}");
        if let Some(cursor) = &page.after {
            params.push(encode(&cursor.value)?);
            let value_n = params.len();
            params.push(encode(&cursor.value)?);
            let value_again_n = params.len();
            params.push(encode(&cursor.tie_breaker)?);
            let tie_n = params.len();
            let comparison = match page.direction {
                SortDirection::Ascending => ">",
                SortDirection::Descending => "<",
            };
            sql.push_str(&format!(
                " AND ({expression} {comparison} :{value_n} \
                 OR ({expression} = :{value_again_n} AND {tie} {comparison} :{tie_n}))"
            ));
        }
        let direction = match page.direction {
            SortDirection::Ascending => "ASC",
            SortDirection::Descending => "DESC",
        };
        params.push(Param::Int(i64::from(page.limit.min(Page::MAX_LIMIT))));
        sql.push_str(&format!(
            " ORDER BY {expression} {direction}, {tie} {direction} FETCH FIRST :{} ROWS ONLY",
            params.len()
        ));
        self.query_entries(path, sql, params).await
    }

    async fn read_file(&self, path: &VirtualPath) -> Result<Vec<u8>, FilesystemError> {
        match self.read_file_bounded(path, usize::MAX).await? {
            Some(body) => Ok(body),
            None => Err(not_found(path.clone(), FilesystemOperation::ReadFile)),
        }
    }

    async fn read_file_bounded(
        &self,
        path: &VirtualPath,
        max_bytes: usize,
    ) -> Result<Option<Vec<u8>>, FilesystemError> {
        let target = path.clone();
        // silent-ok: an unbounded read saturates to the largest representable limit.
        let max = i64::try_from(max_bytes).unwrap_or(i64::MAX);
        self.run(path, FilesystemOperation::ReadFile, move |conn| {
            let op = FilesystemOperation::ReadFile;
            let row = query_opt(
                conn,
                "SELECT CASE WHEN NVL(DBMS_LOB.GETLENGTH(contents), 0) <= :1 THEN contents END, \
                        NVL(DBMS_LOB.GETLENGTH(contents), 0), is_dir \
                 FROM root_filesystem_entries WHERE path = :2",
                &[&max, &Vc::new(target.as_str())],
            )
            .map_err(|error| ora_error(&target, op, error))?;
            let Some(row) = row else {
                return Err(not_found(target.clone(), op));
            };
            let map = |error| ora_error(&target, op, error);
            let is_dir: i64 = row.get(2).map_err(map)?;
            if is_dir != 0 {
                return Err(FilesystemError::Backend {
                    path: target.clone(),
                    operation: op,
                    reason: "is a directory".to_string(),
                });
            }
            let len: i64 = row.get(1).map_err(map)?;
            if len > max {
                return Ok(None);
            }
            let body: Option<Vec<u8>> = row.get(0).map_err(map)?;
            Ok(Some(body.unwrap_or_default()))
        })
        .await
    }

    async fn write_file(&self, path: &VirtualPath, bytes: &[u8]) -> Result<(), FilesystemError> {
        let target = path.clone();
        let bytes = bytes.to_vec();
        let vectors = self.vectors_flag();
        self.run(path, FilesystemOperation::WriteFile, move |conn| {
            ops::write_bytes(conn, &target, bytes, false, vectors)
        })
        .await
    }

    async fn append_file(&self, path: &VirtualPath, bytes: &[u8]) -> Result<(), FilesystemError> {
        let target = path.clone();
        let bytes = bytes.to_vec();
        let vectors = self.vectors_flag();
        self.run(path, FilesystemOperation::AppendFile, move |conn| {
            ops::write_bytes(conn, &target, bytes, true, vectors)
        })
        .await
    }

    async fn list_dir(&self, path: &VirtualPath) -> Result<Vec<DirEntry>, FilesystemError> {
        let target = path.clone();
        self.run(path, FilesystemOperation::ListDir, move |conn| {
            let op = FilesystemOperation::ListDir;
            let exact = ops::exact_kind(conn, &target, op)?;
            if exact == Some(FileType::File) {
                return Err(FilesystemError::Backend {
                    path: target.clone(),
                    operation: op,
                    reason: "not a directory".to_string(),
                });
            }
            let (lower, upper) = path_range(&target);
            let mut rows = Vec::new();
            for row in conn
                .query(
                    "SELECT path, NVL(DBMS_LOB.GETLENGTH(contents), 0), is_dir \
                     FROM root_filesystem_entries WHERE path >= :1 AND path < :2 ORDER BY path",
                    &[&lower, &upper],
                )
                .map_err(|error| ora_error(&target, op, error))?
            {
                let row = row.map_err(|error| ora_error(&target, op, error))?;
                let map = |error| ora_error(&target, op, error);
                let raw: String = row.get(0).map_err(map)?;
                let len: i64 = row.get(1).map_err(map)?;
                let is_dir: i64 = row.get(2).map_err(map)?;
                rows.push((
                    VirtualPath::new(raw)?,
                    if is_dir != 0 { 0 } else { len.max(0) as u64 },
                    if is_dir != 0 {
                        FileType::Directory
                    } else {
                        FileType::File
                    },
                ));
            }
            let children = direct_children(&target, rows);
            if exact == Some(FileType::Directory) && is_not_found(&children) {
                return Ok(Vec::new());
            }
            children
        })
        .await
    }

    async fn list_dir_page(
        &self,
        path: &VirtualPath,
        after: Option<&str>,
        max_entries: usize,
    ) -> Result<Vec<DirEntry>, FilesystemError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }
        let target = path.clone();
        let after = after.unwrap_or_default().to_string();
        let limit = i64::try_from(max_entries.min(Page::MAX_LIMIT as usize))
            .unwrap_or(i64::from(Page::MAX_LIMIT));
        self.run(path, FilesystemOperation::ListDir, move |conn| {
            let op = FilesystemOperation::ListDir;
            let exact = ops::exact_kind(conn, &target, op)?;
            if exact == Some(FileType::File) {
                return Err(FilesystemError::Backend {
                    path: target.clone(),
                    operation: op,
                    reason: "not a directory".to_string(),
                });
            }
            let (lower, upper) = path_range(&target);
            let prefix_chars = lower.0.chars().count() as i64;
            // Oracle binds SQL placeholders by position of occurrence, so each
            // placeholder appears once and in bind order. `''` is NULL in
            // Oracle, so the "no cursor" page omits the keyset predicate
            // instead of comparing against an empty bind.
            let keyset = if after.is_empty() {
                ""
            } else {
                "WHERE name > :5"
            };
            let sql = format!(
                "SELECT name, MAX(is_child_dir) FROM ( \
                   SELECT REGEXP_SUBSTR(tail, '[^/]+', 1, 1) AS name, \
                          CASE WHEN is_dir = 1 OR INSTR(tail, '/') > 0 THEN 1 ELSE 0 END \
                              AS is_child_dir \
                   FROM (SELECT SUBSTR(path, :1 + 1) AS tail, is_dir \
                         FROM root_filesystem_entries WHERE path >= :2 AND path < :3) \
                 ) {keyset} GROUP BY name ORDER BY name FETCH FIRST :4 ROWS ONLY"
            );
            let after_bind = Vc::new(after.clone());
            let mut binds: Vec<&dyn oracle::sql_type::ToSql> = vec![&prefix_chars, &lower, &upper];
            if !after.is_empty() {
                binds.push(&after_bind);
            }
            binds.push(&limit);
            let mut out = Vec::new();
            for row in conn
                .query(&sql, &binds)
                .map_err(|error| ora_error(&target, op, error))?
            {
                let row = row.map_err(|error| ora_error(&target, op, error))?;
                let map = |error| ora_error(&target, op, error);
                let name: String = row.get(0).map_err(map)?;
                let is_dir: i64 = row.get(1).map_err(map)?;
                out.push(DirEntry {
                    path: VirtualPath::new(format!(
                        "{}/{}",
                        target.as_str().trim_end_matches('/'),
                        name
                    ))?,
                    name,
                    file_type: if is_dir != 0 {
                        FileType::Directory
                    } else {
                        FileType::File
                    },
                });
            }
            if out.is_empty() && after.is_empty() && exact.is_none() {
                return Err(not_found(target.clone(), op));
            }
            Ok(out)
        })
        .await
    }

    async fn stat(&self, path: &VirtualPath) -> Result<FileStat, FilesystemError> {
        let target = path.clone();
        self.run(path, FilesystemOperation::Stat, move |conn| {
            ops::stat(conn, &target)
        })
        .await
    }

    async fn delete(&self, path: &VirtualPath) -> Result<(), FilesystemError> {
        let target = path.clone();
        self.run(path, FilesystemOperation::Delete, move |conn| {
            ops::delete(conn, &target)
        })
        .await
    }

    async fn delete_if_version(
        &self,
        path: &VirtualPath,
        expected_version: RecordVersion,
    ) -> Result<(), FilesystemError> {
        // Validate before checking out a session: an out-of-range version can
        // never match a row.
        crate::db::record_version_to_i64(path, expected_version)?;
        let target = path.clone();
        self.run(path, FilesystemOperation::Delete, move |conn| {
            ops::delete_if_version(conn, &target, expected_version)
        })
        .await
    }

    async fn begin(&self, path: &VirtualPath) -> Result<Box<dyn StorageTxn>, FilesystemError> {
        let pool = self.pool.clone();
        let conn = tokio::task::spawn_blocking(move || pool.get())
            .await
            .map_err(|error| FilesystemError::Backend {
                path: path.clone(),
                operation: FilesystemOperation::BeginTxn,
                reason: format!("oracle worker task failed: {error}"),
            })??;
        Ok(Box::new(OracleStorageTxn {
            conn: Some(Arc::new(conn)),
            prefix: path.clone(),
            vectors: self.vectors_flag(),
        }))
    }

    async fn append(&self, path: &VirtualPath, payload: Vec<u8>) -> Result<SeqNo, FilesystemError> {
        let mut seqs = self.append_batch(path, vec![payload]).await?;
        seqs.pop().ok_or_else(|| FilesystemError::Backend {
            path: path.clone(),
            operation: FilesystemOperation::Append,
            reason: "event insert returned no id".to_string(),
        })
    }

    async fn append_batch(
        &self,
        path: &VirtualPath,
        payloads: Vec<Vec<u8>>,
    ) -> Result<Vec<SeqNo>, FilesystemError> {
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        let target = path.clone();
        // One transaction: every payload commits or none does.
        self.run(path, FilesystemOperation::Append, move |conn| {
            ops::append_events(conn, &target, &payloads)
        })
        .await
    }

    async fn tail(
        &self,
        path: &VirtualPath,
        from: SeqNo,
    ) -> Result<Vec<EventRecord>, FilesystemError> {
        self.tail_bounded(path, from, usize::MAX).await
    }

    async fn tail_bounded(
        &self,
        path: &VirtualPath,
        from: SeqNo,
        max_records: usize,
    ) -> Result<Vec<EventRecord>, FilesystemError> {
        if max_records == 0 {
            return Ok(Vec::new());
        }
        let from_raw = i64::try_from(from.get()).map_err(|_| FilesystemError::Backend {
            path: path.clone(),
            operation: FilesystemOperation::Tail,
            reason: "tail cursor exceeds i64".to_string(),
        })?;
        // silent-ok: an unbounded tail saturates to the largest representable limit.
        let limit = i64::try_from(max_records).unwrap_or(i64::MAX);
        let target = path.clone();
        self.run(path, FilesystemOperation::Tail, move |conn| {
            let op = FilesystemOperation::Tail;
            let mut out = Vec::new();
            for row in conn
                .query(
                    "SELECT id, payload FROM root_filesystem_events \
                     WHERE path = :1 AND id > :2 ORDER BY id FETCH FIRST :3 ROWS ONLY",
                    &[&Vc::new(target.as_str()), &from_raw, &limit],
                )
                .map_err(|error| ora_error(&target, op, error))?
            {
                let row = row.map_err(|error| ora_error(&target, op, error))?;
                let id: i64 = row.get(0).map_err(|error| ora_error(&target, op, error))?;
                let payload: Option<Vec<u8>> =
                    row.get(1).map_err(|error| ora_error(&target, op, error))?;
                out.push(EventRecord {
                    seq: ops::seq_no_from_i64(&target, id, op)?,
                    payload: payload.unwrap_or_default(),
                });
            }
            Ok(out)
        })
        .await
    }

    async fn head_seq(
        &self,
        path: &VirtualPath,
        from: SeqNo,
    ) -> Result<Option<SeqNo>, FilesystemError> {
        let from_raw = i64::try_from(from.get()).map_err(|_| FilesystemError::Backend {
            path: path.clone(),
            operation: FilesystemOperation::HeadSeq,
            reason: "head_seq cursor exceeds i64".to_string(),
        })?;
        let target = path.clone();
        self.run(path, FilesystemOperation::HeadSeq, move |conn| {
            let op = FilesystemOperation::HeadSeq;
            let head: Option<i64> = conn
                .query_row_as(
                    "SELECT MAX(id) FROM root_filesystem_events WHERE path = :1 AND id > :2",
                    &[&Vc::new(target.as_str()), &from_raw],
                )
                .map_err(|error| ora_error(&target, op, error))?;
            head.map(|id| ops::seq_no_from_i64(&target, id, op))
                .transpose()
        })
        .await
    }

    async fn reserve_sequence(&self, path: &VirtualPath) -> Result<SeqNo, FilesystemError> {
        let target = path.clone();
        self.run(path, FilesystemOperation::ReserveSeq, move |conn| {
            ops::reserve_sequence(conn, &target, 1)
        })
        .await
    }

    async fn create_dir_all(&self, path: &VirtualPath) -> Result<(), FilesystemError> {
        let target = path.clone();
        self.run(path, FilesystemOperation::CreateDirAll, move |conn| {
            ops::create_dir_all(conn, &target)
        })
        .await
    }
}

/// Multi-key transaction over one checked-out Oracle session. Each operation
/// runs on a blocking thread against the shared session; nothing commits until
/// [`StorageTxn::commit`].
struct OracleStorageTxn {
    conn: Option<Arc<Connection>>,
    prefix: VirtualPath,
    vectors: bool,
}

impl OracleStorageTxn {
    fn check_path(&self, path: &VirtualPath) -> Result<(), FilesystemError> {
        if crate::path_prefix_matches(self.prefix.as_str(), path.as_str()) {
            Ok(())
        } else {
            Err(FilesystemError::PathOutsideMount { path: path.clone() })
        }
    }

    async fn run<T, F>(&self, path: &VirtualPath, body: F) -> Result<T, FilesystemError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, FilesystemError> + Send + 'static,
    {
        self.check_path(path)?;
        let conn = self.conn.clone().ok_or_else(|| FilesystemError::Backend {
            path: self.prefix.clone(),
            operation: FilesystemOperation::BeginTxn,
            reason: "oracle transaction already finished".to_string(),
        })?;
        tokio::task::spawn_blocking(move || body(&conn))
            .await
            .map_err(|error| FilesystemError::Backend {
                path: path.clone(),
                operation: FilesystemOperation::BeginTxn,
                reason: format!("oracle worker task failed: {error}"),
            })?
    }
}

#[async_trait]
impl StorageTxn for OracleStorageTxn {
    async fn put(
        &mut self,
        path: &VirtualPath,
        entry: Entry,
        cas: CasExpectation,
    ) -> Result<RecordVersion, FilesystemError> {
        let target = path.clone();
        let vectors = self.vectors;
        self.run(path, move |conn| {
            ops::put(conn, &target, entry, cas, vectors)
        })
        .await
    }

    async fn get(&mut self, path: &VirtualPath) -> Result<Option<VersionedEntry>, FilesystemError> {
        let target = path.clone();
        self.run(path, move |conn| ops::get(conn, &target)).await
    }

    async fn delete(&mut self, path: &VirtualPath) -> Result<(), FilesystemError> {
        let target = path.clone();
        self.run(path, move |conn| ops::delete(conn, &target)).await
    }

    async fn reserve_sequence(&mut self, path: &VirtualPath) -> Result<SeqNo, FilesystemError> {
        let target = path.clone();
        self.run(path, move |conn| ops::reserve_sequence(conn, &target, 1))
            .await
    }

    async fn reserve_sequence_range(
        &mut self,
        path: &VirtualPath,
        count: u64,
    ) -> Result<SeqNo, FilesystemError> {
        let target = path.clone();
        self.run(path, move |conn| {
            ops::reserve_sequence(conn, &target, count)
        })
        .await
    }

    async fn commit(mut self: Box<Self>) -> Result<(), FilesystemError> {
        let prefix = self.prefix.clone();
        let conn = self.conn.take().ok_or_else(|| FilesystemError::Backend {
            path: prefix.clone(),
            operation: FilesystemOperation::BeginTxn,
            reason: "oracle transaction already finished".to_string(),
        })?;
        tokio::task::spawn_blocking(move || match conn.commit() {
            Ok(()) => Ok(()),
            Err(error) => {
                // silent-ok: the commit error is the one reported.
                let _ = conn.rollback();
                Err(ora_error(&prefix, FilesystemOperation::BeginTxn, error))
            }
        })
        .await
        .map_err(|error| FilesystemError::Backend {
            path: self.prefix.clone(),
            operation: FilesystemOperation::BeginTxn,
            reason: format!("oracle worker task failed: {error}"),
        })?
    }

    async fn rollback(mut self: Box<Self>) {
        if let Some(conn) = self.conn.take() {
            // silent-ok: rollback is best-effort by trait contract.
            let _ = tokio::task::spawn_blocking(move || conn.rollback()).await;
        }
    }
}

impl Drop for OracleStorageTxn {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else {
            return;
        };
        // An abandoned transaction must not leak its row locks into the pool.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                // silent-ok: best-effort cleanup of an abandoned transaction.
                let _ = conn.rollback();
            });
        } else {
            // silent-ok: best-effort cleanup of an abandoned transaction.
            let _ = conn.rollback();
        }
    }
}
