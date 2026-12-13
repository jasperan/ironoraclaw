//! Oracle driver plumbing for [`OracleRootFilesystem`](super::OracleRootFilesystem):
//! the connection pool, bind-parameter helpers, error classification, and the
//! idempotent schema bootstrap.
//!
//! The `oracle` crate is synchronous (ODPI-C). Every function in this module
//! runs on a blocking thread; the async surface in `super` hops there through
//! `tokio::task::spawn_blocking` before touching a [`oracle::Connection`].

use ironclaw_host_api::path::VirtualPath;
use oracle::sql_type::{OracleType, ToSql, ToSqlNull};
use oracle::{Connection, ErrorKind, SqlValue};

use crate::{FilesystemError, FilesystemOperation};

/// A bind parameter that Oracle sees as `VARCHAR2`.
///
/// The `oracle` crate binds Rust strings as `NVARCHAR2`. Comparing an
/// `NVARCHAR2` bind against a `VARCHAR2` column makes Oracle convert the
/// *column*, which disables the primary-key index on `path` and turns every
/// keyed lookup into a full scan. Every path/text bind goes through this type.
#[derive(Debug, Clone)]
pub(super) struct Vc(pub(super) String);

impl Vc {
    pub(super) fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

impl ToSql for Vc {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        // A zero-length VARCHAR2 bind is legal; Oracle stores it as NULL,
        // which callers account for (see the module docs in `super`).
        Ok(OracleType::Varchar2(self.0.len().max(1) as u32))
    }

    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        val.set(&self.0.as_str())
    }
}

impl ToSqlNull for Vc {
    fn oratype_for_null(_conn: &Connection) -> oracle::Result<OracleType> {
        Ok(OracleType::Varchar2(1))
    }
}

/// A bind parameter that Oracle sees as `BLOB` (bodies and event payloads can
/// exceed the 32 KiB `RAW` bind ceiling).
///
/// A zero-length LOB bind is rejected by OCI (`ORA-24801`), so an empty body
/// binds as a NULL `RAW`; every reader maps a NULL body back to `b""`.
pub(super) struct Blob<'a>(pub(super) &'a [u8]);

impl ToSql for Blob<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        if self.0.is_empty() {
            return Ok(OracleType::Raw(1));
        }
        Ok(OracleType::BLOB)
    }

    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        if self.0.is_empty() {
            return val.set_null();
        }
        val.set(&self.0)
    }
}

/// A bind parameter that Oracle sees as `CLOB` (the indexed JSON projection and
/// vector literals can exceed the 4000-byte `VARCHAR2` bind ceiling).
pub(super) struct Clob<'a>(pub(super) &'a str);

impl ToSql for Clob<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(OracleType::CLOB)
    }

    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        val.set(&self.0)
    }
}

/// Owned dynamic bind list for generated SQL (`query`, `query_ordered`).
pub(super) enum Param {
    Text(Vc),
    Int(i64),
}

impl Param {
    pub(super) fn as_sql(&self) -> &dyn ToSql {
        match self {
            Self::Text(value) => value,
            Self::Int(value) => value,
        }
    }
}

pub(super) fn bind_refs(params: &[Param]) -> Vec<&dyn ToSql> {
    params.iter().map(Param::as_sql).collect()
}

/// ORA codes that mean "another writer holds what you need; retry".
const ORA_DEADLOCK: i32 = 60;
const ORA_RESOURCE_BUSY: i32 = 54;
const ORA_SERIALIZE: i32 = 8177;
const ORA_RESOURCE_BUSY_TIMEOUT: i32 = 30006;
/// `ORA-00001: unique constraint violated`.
pub(super) const ORA_UNIQUE: i32 = 1;
/// `ORA-00955: name is already used by an existing object`.
const ORA_NAME_IN_USE: i32 = 955;
/// `ORA-01408: such column list already indexed`.
const ORA_ALREADY_INDEXED: i32 = 1408;
/// `ORA-02275: such a referential constraint already exists`.
const ORA_FK_EXISTS: i32 = 2275;
/// `ORA-00902: invalid datatype` — raised for `VECTOR` before 23ai.
pub(super) const ORA_INVALID_DATATYPE: i32 = 902;
/// `ORA-43853: VECTOR type cannot be used in non-automatic segment space
/// management tablespace` — the schema's default tablespace (e.g. `SYSTEM`)
/// cannot hold `VECTOR` columns.
const ORA_VECTOR_NEEDS_ASSM: i32 = 43853;

pub(super) fn ora_code(error: &oracle::Error) -> Option<i32> {
    error.db_error().map(|db| db.code())
}

pub(super) fn is_unique_violation(error: &oracle::Error) -> bool {
    ora_code(error) == Some(ORA_UNIQUE)
}

pub(super) fn is_no_data(error: &oracle::Error) -> bool {
    error.kind() == ErrorKind::NoDataFound
}

/// Map a driver error onto the filesystem error vocabulary, classifying lock
/// contention as [`FilesystemError::BackendBusy`] so the shared CAS helper
/// retries it like PostgreSQL serialization failures.
pub(super) fn ora_error(
    path: &VirtualPath,
    operation: FilesystemOperation,
    error: oracle::Error,
) -> FilesystemError {
    if matches!(
        ora_code(&error),
        Some(ORA_DEADLOCK | ORA_RESOURCE_BUSY | ORA_SERIALIZE | ORA_RESOURCE_BUSY_TIMEOUT)
    ) {
        return FilesystemError::BackendBusy {
            path: path.clone(),
            operation,
        };
    }
    FilesystemError::Backend {
        path: path.clone(),
        operation,
        reason: error.to_string(),
    }
}

pub(super) fn ora_infrastructure_error(
    operation: FilesystemOperation,
    error: impl std::fmt::Display,
) -> FilesystemError {
    let reason = format!("oracle root filesystem infrastructure error: {error}");
    tracing::debug!(%operation, %reason, "oracle root filesystem infrastructure error");
    crate::db::infrastructure_error(operation, reason)
}

/// Run a query expected to return at most one row.
pub(super) fn query_opt(
    conn: &Connection,
    sql: &str,
    params: &[&dyn ToSql],
) -> oracle::Result<Option<oracle::Row>> {
    match conn.query_row(sql, params) {
        Ok(row) => Ok(Some(row)),
        Err(error) if is_no_data(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Prepare a freshly opened pooled session: binary path ordering regardless of
/// the client's `NLS_LANG`. Every range scan (`path >= :lo AND path < :hi`) and
/// keyset page relies on byte-order comparison, exactly like the `COLLATE "C"`
/// path columns of the PostgreSQL schema.
pub(super) fn prepare_session(conn: &Connection) -> oracle::Result<()> {
    conn.execute("ALTER SESSION SET NLS_COMP = BINARY", &[])?;
    conn.execute("ALTER SESSION SET NLS_SORT = BINARY", &[])?;
    Ok(())
}

/// One schema statement plus the ORA codes that mean "already applied".
struct SchemaStep {
    sql: &'static str,
    already_applied: &'static [i32],
}

const CREATE_TABLE: &[i32] = &[ORA_NAME_IN_USE];
const CREATE_INDEX: &[i32] = &[ORA_NAME_IN_USE, ORA_ALREADY_INDEXED];

/// Idempotent DDL for the Oracle root filesystem. Mirrors the PostgreSQL
/// migrations V26–V34 (entries, records, index specs, events, sequences,
/// ordered projection rows) and adds the Oracle AI Vector Search side table.
///
/// Oracle has no `CREATE TABLE IF NOT EXISTS` before 23ai, so each step tolerates
/// the "already exists" error code instead — the bootstrap replays cleanly
/// against a database that an earlier process already migrated.
const SCHEMA: &[SchemaStep] = &[
    SchemaStep {
        sql: "CREATE TABLE root_filesystem_entries (
                path VARCHAR2(2000) NOT NULL,
                contents BLOB,
                is_dir NUMBER(1) DEFAULT 0 NOT NULL,
                content_type VARCHAR2(255) DEFAULT 'application/octet-stream' NOT NULL,
                kind VARCHAR2(255),
                indexed CLOB DEFAULT '{}' NOT NULL,
                version NUMBER(19) DEFAULT 0 NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                CONSTRAINT root_fs_entries_pk PRIMARY KEY (path),
                CONSTRAINT root_fs_entries_path_ck CHECK (path LIKE '/%'),
                CONSTRAINT root_fs_entries_indexed_ck CHECK (indexed IS JSON)
            )",
        already_applied: CREATE_TABLE,
    },
    SchemaStep {
        sql: "CREATE TABLE root_filesystem_index_specs (
                prefix VARCHAR2(2000) NOT NULL,
                name VARCHAR2(512) NOT NULL,
                keys VARCHAR2(4000) NOT NULL,
                kind VARCHAR2(64) NOT NULL,
                CONSTRAINT root_fs_index_specs_pk PRIMARY KEY (prefix, name)
            )",
        already_applied: CREATE_TABLE,
    },
    SchemaStep {
        sql: "CREATE TABLE root_filesystem_events (
                id NUMBER(19) GENERATED ALWAYS AS IDENTITY ORDER,
                path VARCHAR2(2000) NOT NULL,
                payload BLOB,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                CONSTRAINT root_fs_events_pk PRIMARY KEY (id),
                CONSTRAINT root_fs_events_path_ck CHECK (path LIKE '/%')
            )",
        already_applied: CREATE_TABLE,
    },
    SchemaStep {
        sql: "CREATE INDEX root_fs_events_path_id ON root_filesystem_events (path, id)",
        already_applied: CREATE_INDEX,
    },
    SchemaStep {
        sql: "CREATE TABLE root_filesystem_sequences (
                path VARCHAR2(2000) NOT NULL,
                next_seq NUMBER(19) NOT NULL,
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                CONSTRAINT root_fs_sequences_pk PRIMARY KEY (path),
                CONSTRAINT root_fs_sequences_seq_ck CHECK (next_seq > 0)
            )",
        already_applied: CREATE_TABLE,
    },
    // Ordered projection rows. PostgreSQL stores `k0..k7` as JSONB and leans on
    // JSONB ordering; here each key holds an order-preserving text encoding of
    // the `IndexValue` (see `filter::encode_ordered_value`), so plain
    // `VARCHAR2` comparison under `NLS_COMP=BINARY` gives the same total order
    // as the in-memory reference.
    SchemaStep {
        sql: "CREATE TABLE root_filesystem_ordered_index_rows (
                index_name VARCHAR2(512) NOT NULL,
                path VARCHAR2(2000) NOT NULL,
                k0 VARCHAR2(2000), k1 VARCHAR2(2000), k2 VARCHAR2(2000), k3 VARCHAR2(2000),
                k4 VARCHAR2(2000), k5 VARCHAR2(2000), k6 VARCHAR2(2000), k7 VARCHAR2(2000),
                CONSTRAINT root_fs_ordered_rows_pk PRIMARY KEY (index_name, path),
                CONSTRAINT root_fs_ordered_rows_entry_fk FOREIGN KEY (path)
                    REFERENCES root_filesystem_entries (path) ON DELETE CASCADE
            )",
        already_applied: CREATE_TABLE,
    },
    SchemaStep {
        sql: "CREATE INDEX root_fs_ordered_values ON root_filesystem_ordered_index_rows \
              (index_name, k0, k1)",
        already_applied: CREATE_INDEX,
    },
    SchemaStep {
        sql: "CREATE INDEX root_fs_ordered_rows_path ON root_filesystem_ordered_index_rows (path)",
        already_applied: CREATE_INDEX,
    },
    // Serialization points for `create_subtree_atomic`: the equivalent of the
    // PostgreSQL `pg_advisory_xact_lock(hashtextextended(prefix))`. A writer
    // inserts its prefix here inside the transaction; a concurrent writer for
    // the same prefix blocks on the primary key until the first commits.
    SchemaStep {
        sql: "CREATE TABLE root_filesystem_locks (
                name VARCHAR2(2000) NOT NULL,
                CONSTRAINT root_fs_locks_pk PRIMARY KEY (name)
            )",
        already_applied: CREATE_TABLE,
    },
];

/// Oracle AI Vector Search side table: one `VECTOR` row per
/// `(path, key)` whose indexed value decodes as a little-endian `f32`
/// embedding. Ranked with `VECTOR_DISTANCE(..., COSINE)` instead of the
/// brute-force Rust cosine scan the PostgreSQL and libSQL backends use.
const VECTOR_TABLE: &str = "CREATE TABLE root_filesystem_vectors (
        path VARCHAR2(2000) NOT NULL,
        index_key VARCHAR2(128) NOT NULL,
        dims NUMBER(10) NOT NULL,
        embedding VECTOR(*, FLOAT32) NOT NULL,
        CONSTRAINT root_fs_vectors_pk PRIMARY KEY (path, index_key),
        CONSTRAINT root_fs_vectors_entry_fk FOREIGN KEY (path)
            REFERENCES root_filesystem_entries (path) ON DELETE CASCADE
    )";

const VECTOR_KEY_INDEX: &str =
    "CREATE INDEX root_fs_vectors_key_dims ON root_filesystem_vectors (index_key, dims, path)";

/// Apply the schema. Returns whether the database supports the `VECTOR` type
/// (Oracle AI Database 23ai and later); on older releases vector ranking falls
/// back to the portable brute-force cosine scan.
pub(super) fn apply_schema(conn: &Connection) -> oracle::Result<bool> {
    // Concurrent first boots race on DDL locks (`ORA-00054`); wait for the
    // other session's DDL instead of failing. "Already exists" outcomes are
    // then absorbed per step.
    conn.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT = 60", &[])?;
    for step in SCHEMA {
        execute_ddl(conn, step.sql, step.already_applied)?;
    }
    let vectors = match execute_ddl(conn, VECTOR_TABLE, CREATE_TABLE) {
        Ok(()) => true,
        // Pre-23ai databases and non-ASSM default tablespaces cannot hold a
        // `VECTOR` column; `VectorNearest` then ranks by exact in-process
        // cosine over the indexed projection instead of `VECTOR_DISTANCE`.
        Err(error)
            if matches!(
                ora_code(&error),
                Some(ORA_INVALID_DATATYPE | ORA_VECTOR_NEEDS_ASSM)
            ) =>
        {
            tracing::debug!(
                error = %error,
                "oracle VECTOR column unavailable; vector search uses exact cosine ranking"
            );
            false
        }
        Err(error) => return Err(error),
    };
    if vectors {
        execute_ddl(conn, VECTOR_KEY_INDEX, CREATE_INDEX)?;
    }
    Ok(vectors)
}

fn execute_ddl(conn: &Connection, sql: &str, already_applied: &[i32]) -> oracle::Result<()> {
    match conn.execute(sql, &[]) {
        Ok(_) => Ok(()),
        Err(error)
            if ora_code(&error)
                .is_some_and(|code| already_applied.contains(&code) || code == ORA_FK_EXISTS) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}
