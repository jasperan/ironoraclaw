//! Blocking per-operation bodies for the Oracle root filesystem.
//!
//! Each function takes a borrowed [`Connection`] and runs inside the caller's
//! transaction: the async wrappers in `super` commit on `Ok` and roll back on
//! `Err`, and [`OracleStorageTxn`](super::OracleStorageTxn) defers both to the
//! caller. Oracle opens a transaction implicitly on the first DML statement,
//! so a multi-statement body here is atomic without an explicit `BEGIN`.

use std::collections::{BTreeMap, HashMap};

use ironclaw_host_api::path::VirtualPath;
use oracle::Connection;
use oracle::sql_type::ToSql;

use super::filter::{checked_ordered_value, vector_literal};
use super::sql::{Blob, Clob, Vc, is_unique_violation, ora_error, query_opt};
use crate::db::{
    descendant_path_range, directory_write_error, not_found, record_version_from_i64,
    record_version_to_i64, system_time_from_unix_seconds, virtual_path_prefixes,
};
use crate::vector::decode_embedding_blob;
use crate::{
    AtomicSubtreeEntry, CasExpectation, ContentType, Entry, FileStat, FileType, FilesystemError,
    FilesystemOperation, IndexKey, IndexValue, RecordKind, RecordVersion, SeqNo, VersionedEntry,
};

/// Epoch seconds of a `TIMESTAMP WITH TIME ZONE` column, computed in SQL.
pub(super) const UPDATED_AT_EPOCH: &str =
    "ROUND((CAST(SYS_EXTRACT_UTC(updated_at) AS DATE) - DATE '1970-01-01') * 86400)";

/// Columns selected for a full entry, in the order `row_to_entry` reads them.
pub(super) const ENTRY_COLUMNS: &str = "path, contents, content_type, kind, indexed, version";

/// How many times an upsert retries a lost `ORA-00001` insert race before
/// reporting the backend as busy.
const UNIQUE_RACE_RETRIES: usize = 3;

pub(super) fn path_range(path: &VirtualPath) -> (Vc, Vc) {
    let (lower, upper) = descendant_path_range(path);
    (Vc(lower), Vc(upper))
}

pub(super) fn build_entry(
    path: &VirtualPath,
    body: Option<Vec<u8>>,
    content_type_raw: String,
    kind_raw: Option<String>,
    indexed_raw: Option<String>,
) -> Result<Entry, FilesystemError> {
    let content_type = ContentType::new(content_type_raw).map_err(FilesystemError::Contract)?;
    let kind = kind_raw
        .map(RecordKind::new)
        .transpose()
        .map_err(FilesystemError::Contract)?;
    let indexed: BTreeMap<IndexKey, IndexValue> = match indexed_raw.as_deref() {
        None | Some("") | Some("null") => BTreeMap::new(),
        Some(raw) => {
            serde_json::from_str(raw).map_err(|_| FilesystemError::DeserializeIndexed {
                path: path.clone(),
                operation: FilesystemOperation::ReadFile,
            })?
        }
    };
    Ok(Entry {
        // Oracle stores an empty BLOB bind as NULL; NULL reads back as empty.
        body: body.unwrap_or_default(),
        content_type,
        kind,
        indexed,
    })
}

/// Map an `ENTRY_COLUMNS` row onto a [`VersionedEntry`].
pub(super) fn row_to_entry(
    row: &oracle::Row,
    fallback: &VirtualPath,
    operation: FilesystemOperation,
) -> Result<VersionedEntry, FilesystemError> {
    let map = |error| ora_error(fallback, operation, error);
    let raw_path: String = row.get(0).map_err(map)?;
    let path = VirtualPath::new(raw_path)?;
    let body: Option<Vec<u8>> = row.get(1).map_err(map)?;
    let content_type: String = row.get(2).map_err(map)?;
    let kind: Option<String> = row.get(3).map_err(map)?;
    let indexed: Option<String> = row.get(4).map_err(map)?;
    let version_raw: i64 = row.get(5).map_err(map)?;
    let entry = build_entry(&path, body, content_type, kind, indexed)?;
    let version = record_version_from_i64(&path, version_raw)?;
    Ok(VersionedEntry {
        path,
        entry,
        version,
    })
}

pub(super) fn get(
    conn: &Connection,
    path: &VirtualPath,
) -> Result<Option<VersionedEntry>, FilesystemError> {
    let op = FilesystemOperation::ReadFile;
    let row = query_opt(
        conn,
        &format!("SELECT {ENTRY_COLUMNS}, is_dir FROM root_filesystem_entries WHERE path = :1"),
        &[&Vc::new(path.as_str())],
    )
    .map_err(|error| ora_error(path, op, error))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let is_dir: i64 = row.get(6).map_err(|error| ora_error(path, op, error))?;
    if is_dir != 0 {
        return Ok(None);
    }
    row_to_entry(&row, path, op).map(Some)
}

/// `(is_dir, version)` of the exact row, locked `FOR UPDATE` so the rest of
/// the caller's transaction sees a stable incarnation.
fn lock_exact(
    conn: &Connection,
    path: &VirtualPath,
    operation: FilesystemOperation,
) -> Result<Option<(bool, i64)>, FilesystemError> {
    let row = query_opt(
        conn,
        "SELECT is_dir, version FROM root_filesystem_entries WHERE path = :1 FOR UPDATE",
        &[&Vc::new(path.as_str())],
    )
    .map_err(|error| ora_error(path, operation, error))?;
    row.map(|row| {
        let is_dir: i64 = row.get(0).map_err(|e| ora_error(path, operation, e))?;
        let version: i64 = row.get(1).map_err(|e| ora_error(path, operation, e))?;
        Ok((is_dir != 0, version))
    })
    .transpose()
}

pub(super) fn has_child(
    conn: &Connection,
    path: &VirtualPath,
    operation: FilesystemOperation,
) -> Result<bool, FilesystemError> {
    let (lower, upper) = path_range(path);
    let row = query_opt(
        conn,
        "SELECT 1 FROM root_filesystem_entries WHERE path >= :1 AND path < :2 \
         FETCH FIRST 1 ROWS ONLY",
        &[&lower, &upper],
    )
    .map_err(|error| ora_error(path, operation, error))?;
    Ok(row.is_some())
}

struct EncodedEntry {
    indexed_json: String,
    kind: Option<Vc>,
    content_type: Vc,
}

fn encode_entry(
    path: &VirtualPath,
    entry: &Entry,
    operation: FilesystemOperation,
) -> Result<EncodedEntry, FilesystemError> {
    let indexed_json =
        serde_json::to_string(&entry.indexed).map_err(|_| FilesystemError::SerializeIndexed {
            path: path.clone(),
            operation,
        })?;
    Ok(EncodedEntry {
        indexed_json,
        kind: entry.kind.as_ref().map(|kind| Vc::new(kind.as_str())),
        content_type: Vc::new(entry.content_type.as_str()),
    })
}

fn insert_entry(
    conn: &Connection,
    path: &VirtualPath,
    entry: &Entry,
    encoded: &EncodedEntry,
) -> oracle::Result<()> {
    conn.execute(
        "INSERT INTO root_filesystem_entries \
             (path, contents, is_dir, content_type, kind, indexed, version) \
         VALUES (:1, :2, 0, :3, :4, :5, 1)",
        &[
            &Vc::new(path.as_str()),
            &Blob(&entry.body),
            &encoded.content_type,
            &encoded.kind,
            &Clob(&encoded.indexed_json),
        ],
    )
    .map(|_| ())
}

fn update_entry(
    conn: &Connection,
    path: &VirtualPath,
    entry: &Entry,
    encoded: &EncodedEntry,
) -> oracle::Result<()> {
    conn.execute(
        "UPDATE root_filesystem_entries \
         SET contents = :1, content_type = :2, kind = :3, indexed = :4, \
             version = version + 1, updated_at = SYSTIMESTAMP \
         WHERE path = :5 AND is_dir = 0",
        &[
            &Blob(&entry.body),
            &encoded.content_type,
            &encoded.kind,
            &Clob(&encoded.indexed_json),
            &Vc::new(path.as_str()),
        ],
    )
    .map(|_| ())
}

/// CAS put. The exact row is locked first, then the directory invariant and the
/// CAS precondition are checked against that locked incarnation, then the
/// write, the vector rows and the ordered projection are maintained — all in
/// the caller's single transaction.
pub(super) fn put(
    conn: &Connection,
    path: &VirtualPath,
    entry: Entry,
    cas: CasExpectation,
    vectors: bool,
) -> Result<RecordVersion, FilesystemError> {
    let op = FilesystemOperation::WriteFile;
    let encoded = encode_entry(path, &entry, op)?;
    for attempt in 0..UNIQUE_RACE_RETRIES {
        let exact = lock_exact(conn, path, op)?;
        if matches!(exact, Some((true, _))) || has_child(conn, path, op)? {
            return Err(directory_write_error(path.clone()));
        }
        let current = exact
            .map(|(_, version)| record_version_from_i64(path, version))
            .transpose()?;
        let next = match (cas, current) {
            (CasExpectation::Absent, Some(found)) => {
                return Err(FilesystemError::VersionMismatch {
                    path: path.clone(),
                    expected: None,
                    found: Some(found),
                });
            }
            (CasExpectation::Version(expected), current) if current != Some(expected) => {
                return Err(FilesystemError::VersionMismatch {
                    path: path.clone(),
                    expected: Some(expected),
                    found: current,
                });
            }
            (_, Some(found)) => {
                update_entry(conn, path, &entry, &encoded).map_err(|e| ora_error(path, op, e))?;
                found.next()
            }
            (_, None) => match insert_entry(conn, path, &entry, &encoded) {
                Ok(()) => RecordVersion::from_backend(1),
                // A concurrent writer inserted the row between our lock probe
                // (which found nothing to lock) and the insert. Re-run against
                // the now-visible row so the CAS arm is decided on it.
                Err(error) if is_unique_violation(&error) && attempt + 1 < UNIQUE_RACE_RETRIES => {
                    continue;
                }
                Err(error) if is_unique_violation(&error) => {
                    return Err(FilesystemError::BackendBusy {
                        path: path.clone(),
                        operation: op,
                    });
                }
                Err(error) => return Err(ora_error(path, op, error)),
            },
        };
        refresh_derived_rows(conn, path, &entry.indexed, vectors, op)?;
        return Ok(next);
    }
    Err(FilesystemError::BackendBusy {
        path: path.clone(),
        operation: op,
    })
}

/// Legacy bytes write: resets record metadata and bumps the version.
pub(super) fn write_bytes(
    conn: &Connection,
    path: &VirtualPath,
    bytes: Vec<u8>,
    append: bool,
    vectors: bool,
) -> Result<(), FilesystemError> {
    let op = if append {
        FilesystemOperation::AppendFile
    } else {
        FilesystemOperation::WriteFile
    };
    let directory_error = || {
        if append {
            crate::db::directory_append_error(path.clone())
        } else {
            directory_write_error(path.clone())
        }
    };
    for attempt in 0..UNIQUE_RACE_RETRIES {
        let exact = lock_exact(conn, path, op)?;
        if matches!(exact, Some((true, _))) || has_child(conn, path, op)? {
            return Err(directory_error());
        }
        let body = if append && exact.is_some() {
            let mut existing = get(conn, path)?.map(|e| e.entry.body).unwrap_or_default();
            existing.extend_from_slice(&bytes);
            existing
        } else {
            bytes.clone()
        };
        let entry = Entry::bytes(body);
        let encoded = encode_entry(path, &entry, op)?;
        if exact.is_some() {
            update_entry(conn, path, &entry, &encoded).map_err(|e| ora_error(path, op, e))?;
        } else {
            match insert_entry(conn, path, &entry, &encoded) {
                Ok(()) => {}
                Err(error) if is_unique_violation(&error) && attempt + 1 < UNIQUE_RACE_RETRIES => {
                    continue;
                }
                Err(error) => return Err(ora_error(path, op, error)),
            }
        }
        return refresh_derived_rows(conn, path, &entry.indexed, vectors, op);
    }
    Err(FilesystemError::BackendBusy {
        path: path.clone(),
        operation: op,
    })
}

/// Maintain the rows derived from an entry's indexed projection: the
/// Oracle AI Vector Search rows and the ordered-index projection rows.
///
/// PostgreSQL maintains its ordered projection with a static trigger set and
/// ranks vectors by scanning JSON. Here both live in side tables refreshed in
/// the writer's own transaction, so a reader never sees an entry without its
/// derived rows. Semantics match the PostgreSQL trigger: a spec projects only
/// the subtree of its declared prefix, the most specific declaration of a name
/// wins, a row projects only when every key is present, and declaration never
/// backfills.
fn refresh_derived_rows(
    conn: &Connection,
    path: &VirtualPath,
    indexed: &BTreeMap<IndexKey, IndexValue>,
    vectors: bool,
    operation: FilesystemOperation,
) -> Result<(), FilesystemError> {
    let map = |error| ora_error(path, operation, error);
    let path_bind = Vc::new(path.as_str());
    if vectors {
        conn.execute(
            "DELETE FROM root_filesystem_vectors WHERE path = :1",
            &[&path_bind],
        )
        .map_err(map)?;
        for (key, value) in indexed {
            let IndexValue::Bytes(bytes) = value else {
                continue;
            };
            let Some(embedding) = decode_embedding_blob(bytes) else {
                continue;
            };
            // Zero-norm and non-finite vectors can never score under cosine
            // similarity (the shared reference returns `None`), so they are
            // not stored for ranking.
            let norm: f32 = embedding.iter().map(|v| v * v).sum();
            if !(norm.is_finite() && norm > 0.0) {
                continue;
            }
            let literal = vector_literal(&embedding);
            conn.execute(
                "INSERT INTO root_filesystem_vectors (path, index_key, dims, embedding) \
                 VALUES (:1, :2, :3, TO_VECTOR(:4, *, FLOAT32))",
                &[
                    &path_bind,
                    &Vc::new(key.as_str()),
                    &(embedding.len() as i64),
                    &Clob(&literal),
                ],
            )
            .map_err(map)?;
        }
    }

    conn.execute(
        "DELETE FROM root_filesystem_ordered_index_rows WHERE path = :1",
        &[&path_bind],
    )
    .map_err(map)?;
    if indexed.is_empty() {
        return Ok(());
    }
    let ancestors = crate::index::ancestor_prefixes(path.as_str());
    let placeholders: Vec<String> = (1..=ancestors.len()).map(|n| format!(":{n}")).collect();
    let sql = format!(
        "SELECT prefix, name, keys FROM root_filesystem_index_specs \
         WHERE kind IN ('exact', 'prefix') AND prefix IN ({})",
        placeholders.join(", ")
    );
    let binds: Vec<Vc> = ancestors.iter().map(|prefix| Vc::new(*prefix)).collect();
    let refs: Vec<&dyn ToSql> = binds.iter().map(|bind| bind as &dyn ToSql).collect();
    // Most specific declaration per index name wins.
    let mut specs: HashMap<String, (usize, Vec<String>)> = HashMap::new();
    for row in conn.query(&sql, &refs).map_err(map)? {
        let row = row.map_err(map)?;
        let prefix: String = row.get(0).map_err(map)?;
        let name: String = row.get(1).map_err(map)?;
        let keys_raw: String = row.get(2).map_err(map)?;
        let keys: Vec<String> =
            serde_json::from_str(&keys_raw).map_err(|_| FilesystemError::DeserializeIndexed {
                path: path.clone(),
                operation,
            })?;
        let depth = prefix.len();
        match specs.get(&name) {
            Some((existing, _)) if *existing >= depth => {}
            _ => {
                specs.insert(name, (depth, keys));
            }
        }
    }
    for (name, (_, keys)) in specs {
        if keys.is_empty() || keys.len() > crate::index::MAX_ORDERED_INDEX_KEYS {
            continue;
        }
        let mut values = Vec::with_capacity(keys.len());
        for key in &keys {
            let Some(value) = IndexKey::new(key.clone())
                .ok()
                .and_then(|key| indexed.get(&key))
            else {
                break;
            };
            values.push(checked_ordered_value(path, value)?);
        }
        if values.len() != keys.len() {
            continue;
        }
        let mut columns = vec!["index_name".to_string(), "path".to_string()];
        let mut params: Vec<Vc> = vec![Vc::new(name), path_bind.clone()];
        for (position, value) in values.into_iter().enumerate() {
            columns.push(format!("k{position}"));
            params.push(Vc(value));
        }
        let placeholders: Vec<String> = (1..=params.len()).map(|n| format!(":{n}")).collect();
        let refs: Vec<&dyn ToSql> = params.iter().map(|bind| bind as &dyn ToSql).collect();
        conn.execute(
            &format!(
                "INSERT INTO root_filesystem_ordered_index_rows ({}) VALUES ({})",
                columns.join(", "),
                placeholders.join(", ")
            ),
            &refs,
        )
        .map_err(map)?;
    }
    Ok(())
}

pub(super) fn stat(conn: &Connection, path: &VirtualPath) -> Result<FileStat, FilesystemError> {
    let op = FilesystemOperation::Stat;
    let row = query_opt(
        conn,
        &format!(
            "SELECT NVL(DBMS_LOB.GETLENGTH(contents), 0), is_dir, {UPDATED_AT_EPOCH} \
             FROM root_filesystem_entries WHERE path = :1"
        ),
        &[&Vc::new(path.as_str())],
    )
    .map_err(|error| ora_error(path, op, error))?;
    if let Some(row) = row {
        let map = |error| ora_error(path, op, error);
        let len: i64 = row.get(0).map_err(map)?;
        let is_dir: i64 = row.get(1).map_err(map)?;
        let epoch: Option<i64> = row.get(2).map_err(map)?;
        let is_dir = is_dir != 0;
        return Ok(FileStat {
            path: path.clone(),
            file_type: if is_dir {
                FileType::Directory
            } else {
                FileType::File
            },
            len: if is_dir { 0 } else { len.max(0) as u64 },
            modified: epoch.and_then(system_time_from_unix_seconds),
            sensitive: false,
        });
    }
    if has_child(conn, path, op)? {
        return Ok(FileStat {
            path: path.clone(),
            file_type: FileType::Directory,
            len: 0,
            modified: None,
            sensitive: false,
        });
    }
    Err(not_found(path.clone(), op))
}

/// `(len, file_type)` of the exact row, unlocked (read-only callers).
pub(super) fn exact_kind(
    conn: &Connection,
    path: &VirtualPath,
    operation: FilesystemOperation,
) -> Result<Option<FileType>, FilesystemError> {
    let row = query_opt(
        conn,
        "SELECT is_dir FROM root_filesystem_entries WHERE path = :1",
        &[&Vc::new(path.as_str())],
    )
    .map_err(|error| ora_error(path, operation, error))?;
    row.map(|row| {
        let is_dir: i64 = row.get(0).map_err(|e| ora_error(path, operation, e))?;
        Ok(if is_dir != 0 {
            FileType::Directory
        } else {
            FileType::File
        })
    })
    .transpose()
}

pub(super) fn delete(conn: &Connection, path: &VirtualPath) -> Result<(), FilesystemError> {
    let op = FilesystemOperation::Delete;
    let (lower, upper) = path_range(path);
    let path_bind = Vc::new(path.as_str());
    let binds: [&dyn ToSql; 3] = [&path_bind, &lower, &upper];
    // Vector and ordered-projection rows go with their entries through
    // `ON DELETE CASCADE`.
    let deleted = conn
        .execute(
            "DELETE FROM root_filesystem_entries \
             WHERE path = :1 OR (path >= :2 AND path < :3)",
            &binds,
        )
        .map_err(|error| ora_error(path, op, error))?
        .row_count()
        .map_err(|error| ora_error(path, op, error))?;
    if deleted == 0 {
        return Err(not_found(path.clone(), op));
    }
    // Sweep the append-event log and sequence counters for the subtree so a
    // delete/recreate never replays stale history or resumes stale counters.
    for table in ["root_filesystem_events", "root_filesystem_sequences"] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE path = :1 OR (path >= :2 AND path < :3)"),
            &binds,
        )
        .map_err(|error| ora_error(path, op, error))?;
    }
    Ok(())
}

pub(super) fn delete_if_version(
    conn: &Connection,
    path: &VirtualPath,
    expected: RecordVersion,
) -> Result<(), FilesystemError> {
    let op = FilesystemOperation::Delete;
    let expected_raw = record_version_to_i64(path, expected)?;
    let row = query_opt(
        conn,
        "SELECT version FROM root_filesystem_entries \
         WHERE path = :1 AND is_dir = 0 FOR UPDATE",
        &[&Vc::new(path.as_str())],
    )
    .map_err(|error| ora_error(path, op, error))?;
    let Some(row) = row else {
        return Err(not_found(path.clone(), op));
    };
    let version: i64 = row.get(0).map_err(|error| ora_error(path, op, error))?;
    if version != expected_raw {
        return Err(FilesystemError::VersionMismatch {
            path: path.clone(),
            expected: Some(expected),
            found: Some(record_version_from_i64(path, version)?),
        });
    }
    conn.execute(
        "DELETE FROM root_filesystem_entries WHERE path = :1 AND is_dir = 0 AND version = :2",
        &[&Vc::new(path.as_str()), &expected_raw],
    )
    .map_err(|error| ora_error(path, op, error))?;
    Ok(())
}

pub(super) fn create_subtree(
    conn: &Connection,
    prefix: &VirtualPath,
    entries: Vec<AtomicSubtreeEntry>,
    vectors: bool,
) -> Result<Vec<RecordVersion>, FilesystemError> {
    let op = FilesystemOperation::CreateSubtreeAtomic;
    let lock = Vc::new(prefix.as_str());
    // Serialize publishers of the same prefix: a second writer blocks on this
    // primary key until the first commits (the lock row is removed before
    // commit, so it then proceeds and observes the published subtree).
    match conn.execute(
        "INSERT INTO root_filesystem_locks (name) VALUES (:1)",
        &[&lock],
    ) {
        Ok(_) => {}
        Err(error) if is_unique_violation(&error) => {
            return Err(FilesystemError::BackendBusy {
                path: prefix.clone(),
                operation: op,
            });
        }
        Err(error) => return Err(ora_error(prefix, op, error)),
    }
    let (lower, upper) = path_range(prefix);
    let existing = query_opt(
        conn,
        "SELECT version FROM root_filesystem_entries \
         WHERE path = :1 OR (path >= :2 AND path < :3) FETCH FIRST 1 ROWS ONLY",
        &[&lock, &lower, &upper],
    )
    .map_err(|error| ora_error(prefix, op, error))?;
    if let Some(row) = existing {
        let version: i64 = row.get(0).map_err(|error| ora_error(prefix, op, error))?;
        return Err(FilesystemError::VersionMismatch {
            path: prefix.clone(),
            expected: None,
            found: Some(record_version_from_i64(prefix, version)?),
        });
    }
    let mut versions = Vec::with_capacity(entries.len());
    for item in entries {
        if has_child(conn, &item.path, op)? {
            return Err(FilesystemError::VersionMismatch {
                path: item.path,
                expected: None,
                found: None,
            });
        }
        let encoded = encode_entry(&item.path, &item.entry, op)?;
        match insert_entry(conn, &item.path, &item.entry, &encoded) {
            Ok(()) => {}
            Err(error) if is_unique_violation(&error) => {
                return Err(FilesystemError::VersionMismatch {
                    path: item.path,
                    expected: None,
                    found: None,
                });
            }
            Err(error) => return Err(ora_error(&item.path, op, error)),
        }
        refresh_derived_rows(conn, &item.path, &item.entry.indexed, vectors, op)?;
        versions.push(RecordVersion::from_backend(1));
    }
    conn.execute(
        "DELETE FROM root_filesystem_locks WHERE name = :1",
        &[&lock],
    )
    .map_err(|error| ora_error(prefix, op, error))?;
    Ok(versions)
}

pub(super) fn create_dir_all(conn: &Connection, path: &VirtualPath) -> Result<(), FilesystemError> {
    let op = FilesystemOperation::CreateDirAll;
    for prefix in virtual_path_prefixes(path)? {
        let bind = Vc::new(prefix.as_str());
        let mut inserted = false;
        for _ in 0..UNIQUE_RACE_RETRIES {
            match conn.execute(
                "MERGE INTO root_filesystem_entries target \
                 USING (SELECT :1 AS path FROM dual) source ON (target.path = source.path) \
                 WHEN NOT MATCHED THEN INSERT (path, contents, is_dir) \
                 VALUES (source.path, NULL, 1)",
                &[&bind],
            ) {
                Ok(_) => {
                    inserted = true;
                    break;
                }
                Err(error) if is_unique_violation(&error) => continue,
                Err(error) => return Err(ora_error(&prefix, op, error)),
            }
        }
        if !inserted {
            return Err(FilesystemError::BackendBusy {
                path: prefix,
                operation: op,
            });
        }
        if exact_kind(conn, &prefix, op)? == Some(FileType::File) {
            return Err(FilesystemError::Backend {
                path: prefix,
                operation: op,
                reason: "file exists where directory is required".to_string(),
            });
        }
    }
    Ok(())
}

/// Reserve `count` consecutive sequence numbers for `path`, returning the last.
pub(super) fn reserve_sequence(
    conn: &Connection,
    path: &VirtualPath,
    count: u64,
) -> Result<SeqNo, FilesystemError> {
    let op = FilesystemOperation::ReserveSeq;
    if count == 0 {
        return Ok(SeqNo::ZERO);
    }
    let count = i64::try_from(count).map_err(|_| FilesystemError::Backend {
        path: path.clone(),
        operation: op,
        reason: "sequence reservation range exceeds i64".to_string(),
    })?;
    let bind = Vc::new(path.as_str());
    for _ in 0..UNIQUE_RACE_RETRIES {
        let merged = conn.execute(
            "MERGE INTO root_filesystem_sequences target \
             USING (SELECT :1 AS path FROM dual) source ON (target.path = source.path) \
             WHEN MATCHED THEN UPDATE SET next_seq = target.next_seq + :2, \
                 updated_at = SYSTIMESTAMP \
             WHEN NOT MATCHED THEN INSERT (path, next_seq) VALUES (source.path, :3)",
            &[&bind, &count, &(count + 1)],
        );
        match merged {
            Ok(_) => {}
            Err(error) if is_unique_violation(&error) => continue,
            Err(error) => return Err(ora_error(path, op, error)),
        }
        // The MERGE holds the row lock until commit, so this read sees our own
        // increment and no concurrent one.
        let next: i64 = conn
            .query_row_as(
                "SELECT next_seq FROM root_filesystem_sequences WHERE path = :1",
                &[&bind],
            )
            .map_err(|error| ora_error(path, op, error))?;
        return seq_no_from_i64(path, next - 1, op);
    }
    Err(FilesystemError::BackendBusy {
        path: path.clone(),
        operation: op,
    })
}

pub(super) fn seq_no_from_i64(
    path: &VirtualPath,
    raw: i64,
    operation: FilesystemOperation,
) -> Result<SeqNo, FilesystemError> {
    u64::try_from(raw)
        .map(SeqNo::from_backend)
        .map_err(|_| FilesystemError::Backend {
            path: path.clone(),
            operation,
            reason: format!("event seq {raw} is not representable"),
        })
}

pub(super) fn append_events(
    conn: &Connection,
    path: &VirtualPath,
    payloads: &[Vec<u8>],
) -> Result<Vec<SeqNo>, FilesystemError> {
    let op = FilesystemOperation::Append;
    let mut statement = conn
        .statement(
            "INSERT INTO root_filesystem_events (path, payload) VALUES (:1, :2) \
             RETURNING id INTO :3",
        )
        .build()
        .map_err(|error| ora_error(path, op, error))?;
    let bind = Vc::new(path.as_str());
    let mut seqs = Vec::with_capacity(payloads.len());
    for payload in payloads {
        statement
            .execute(&[&bind, &Blob(payload), &oracle::sql_type::OracleType::Int64])
            .map_err(|error| ora_error(path, op, error))?;
        let ids: Vec<i64> = statement
            .returned_values(3)
            .map_err(|error| ora_error(path, op, error))?;
        let id = ids
            .first()
            .copied()
            .ok_or_else(|| FilesystemError::Backend {
                path: path.clone(),
                operation: op,
                reason: "event insert returned no id".to_string(),
            })?;
        seqs.push(seq_no_from_i64(path, id, op)?);
    }
    Ok(seqs)
}
