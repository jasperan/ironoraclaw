// arch-exempt: large_file, one-file Oracle port of postgres.rs (1.8k) like its libSQL/Postgres siblings under ADR 0003, plan #0003
//! Oracle AI Database–backed [`TriggerRepository`].
//!
//! A statement-for-statement port of the PostgreSQL repository: the same two
//! tables, the same column set (timestamps stay RFC 3339 nanosecond text so
//! byte order is time order), the same lock-then-update transaction shapes.
//! Dialect differences are local to this file:
//!
//! - `ON CONFLICT … DO UPDATE` becomes `MERGE`; a concurrent first insert that
//!   loses the race (`ORA-00001`) is retried as an update.
//! - `UPDATE/DELETE … RETURNING *` becomes lock (`SELECT … FOR UPDATE`) or
//!   update, then re-select inside the same transaction.
//! - `IS NOT DISTINCT FROM` becomes `DECODE(column, :bind, 1, 0) = 1`, which
//!   treats two NULLs as equal.
//! - Oracle stores `''` as NULL, so the only column that can legitimately be
//!   empty (`schedule_expression` for one-shot schedules) is nullable and reads
//!   NULL back as the empty string.
//!
//! The `oracle` crate is synchronous (ODPI-C); every call hops to a blocking
//! thread, and one closure is one transaction (commit on `Ok`, rollback on
//! `Err`).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use ironclaw_host_api::turn::TurnRunId;
use ironclaw_host_api::{
    Timestamp,
    ids::{AgentId, ProjectId, TenantId, ThreadId, UserId},
};
use oracle::sql_type::{OracleType, ToSql};
use oracle::{Connection, Row, SqlValue};

use crate::{
    ActiveTriggerScanCursor, AutomationName, ClaimDueFireOutcome, ClaimDueFireRequest,
    ClaimManualFireRequest, ClaimedTriggerFire, ClearActiveFireRequest, FireAcceptedRequest,
    FirePermanentFailedRequest, FireReplayedRequest, FireRetryableFailedRequest,
    FireTerminalFailedRequest, TriggerError, TriggerId, TriggerRecord, TriggerRepository,
    TriggerRunHistoryStatus, TriggerRunRecord, TriggerRunStatus, TriggerSchedule,
    TriggerSourceKind, TriggerState, reject_failed_result_after_active_run,
    reject_non_future_next_run_at, reject_run_ref_rewrite, trigger_run_history_status_text,
};

const TRIGGER_COLUMNS: &str = "\
    trigger_id, tenant_id, creator_user_id, agent_id, project_id, \
    name, source, schedule_expression, schedule_timezone, schedule_kind, prompt, \
    state, next_run_at, last_run_at, last_fired_slot, last_status, \
    active_fire_slot, active_run_ref, created_at, schedule_at, delivery_target, execution_spec_json";
const TRIGGER_RUN_COLUMNS: &str = "\
    tenant_id, trigger_id, fire_slot, source, run_id, thread_id, status, submitted_at, completed_at";
/// Oracle has no `IN`-list larger than 1000 expressions; batch lookups chunk.
const MAX_IN_LIST: usize = 500;
const MERGE_RETRIES: usize = 3;

/// `ORA-00001: unique constraint violated`.
const ORA_UNIQUE: i32 = 1;
/// `ORA-00955: name is already used by an existing object`.
const ORA_NAME_IN_USE: i32 = 955;
/// `ORA-01408: such column list already indexed`.
const ORA_ALREADY_INDEXED: i32 = 1408;
/// `ORA-01430: column being added already exists in table`.
const ORA_COLUMN_EXISTS: i32 = 1430;

/// Oracle AI Database–backed [`TriggerRepository`] storing trigger records.
///
/// Shares the session pool of the Oracle root filesystem
/// (`ironclaw_filesystem::OracleConnectionPool::shared_pool`), so one
/// deployment opens one pool against one schema.
pub struct OracleTriggerRepository {
    pool: Arc<oracle::pool::Pool>,
}

impl OracleTriggerRepository {
    pub fn new(pool: Arc<oracle::pool::Pool>) -> Self {
        Self { pool }
    }

    /// Create the trigger tables and indexes. Idempotent and safe to run
    /// concurrently: "already exists" errors are the success signal.
    pub async fn run_migrations(&self) -> Result<(), TriggerError> {
        self.run("run trigger migrations", |conn| {
            // Concurrent first boots race on DDL locks (`ORA-00054`); wait for
            // the other session instead of failing.
            conn.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT = 60", &[])
                .map_err(|error| backend_error("run trigger migrations", error))?;
            for statement in ORACLE_TRIGGER_SCHEMA {
                if let Err(error) = conn.execute(statement, &[]) {
                    let already_applied = matches!(
                        ora_code(&error),
                        Some(ORA_NAME_IN_USE | ORA_ALREADY_INDEXED | ORA_COLUMN_EXISTS)
                    );
                    if !already_applied {
                        return Err(backend_error("run trigger migrations", error));
                    }
                }
            }
            Ok(())
        })
        .await
    }

    async fn run<T, F>(&self, operation: &'static str, body: F) -> Result<T, TriggerError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, TriggerError> + Send + 'static,
    {
        let pool = Arc::clone(&self.pool);
        tokio::task::spawn_blocking(move || {
            let conn = pool
                .get()
                .map_err(|error| backend_error("connect trigger repository", error))?;
            if conn.is_new_connection() {
                conn.execute("ALTER SESSION SET NLS_COMP = BINARY NLS_SORT = BINARY", &[])
                    .map_err(|error| backend_error("prepare trigger session", error))?;
            }
            match body(&conn) {
                Ok(value) => {
                    conn.commit()
                        .map_err(|error| backend_error(operation, error))?;
                    Ok(value)
                }
                Err(error) => {
                    if let Err(rollback_error) = conn.rollback() {
                        tracing::debug!(
                            operation,
                            error = %rollback_error,
                            "oracle trigger rollback failed"
                        );
                    }
                    Err(error)
                }
            }
        })
        .await
        .map_err(|error| backend_error(operation, error))?
    }
}

#[async_trait]
impl TriggerRepository for OracleTriggerRepository {
    async fn upsert_trigger(&self, record: TriggerRecord) -> Result<(), TriggerError> {
        record.validate()?;
        let row = TriggerRow::from_record(&record)?;
        self.run("upsert trigger record", move |conn| {
            let sql = "\
                MERGE INTO trigger_records t
                USING (SELECT :p_tenant_id AS tenant_id, :p_trigger_id AS trigger_id FROM dual) s
                   ON (t.tenant_id = s.tenant_id AND t.trigger_id = s.trigger_id)
                 WHEN MATCHED THEN UPDATE SET
                    creator_user_id = :p_creator_user_id,
                    agent_id = :p_agent_id,
                    project_id = :p_project_id,
                    name = :p_name,
                    source = :p_source,
                    schedule_expression = :p_schedule_expression,
                    schedule_timezone = :p_schedule_timezone,
                    schedule_kind = :p_schedule_kind,
                    prompt = :p_prompt,
                    state = :p_state,
                    next_run_at = :p_next_run_at,
                    last_run_at = :p_last_run_at,
                    last_fired_slot = :p_last_fired_slot,
                    last_status = :p_last_status,
                    active_fire_slot = :p_active_fire_slot,
                    active_run_ref = :p_active_run_ref,
                    schedule_at = :p_schedule_at,
                    delivery_target = :p_delivery_target,
                    execution_spec_json = :p_execution_spec_json
                 WHEN NOT MATCHED THEN INSERT (
                    trigger_id, tenant_id, creator_user_id, agent_id, project_id,
                    name, source, schedule_expression, schedule_timezone, schedule_kind, prompt,
                    state, next_run_at, last_run_at, last_fired_slot, last_status,
                    active_fire_slot, active_run_ref, created_at, schedule_at, delivery_target,
                    execution_spec_json
                 ) VALUES (
                    :p_trigger_id, :p_tenant_id, :p_creator_user_id, :p_agent_id, :p_project_id,
                    :p_name, :p_source, :p_schedule_expression, :p_schedule_timezone,
                    :p_schedule_kind, :p_prompt, :p_state, :p_next_run_at, :p_last_run_at,
                    :p_last_fired_slot, :p_last_status, :p_active_fire_slot, :p_active_run_ref,
                    :p_created_at, :p_schedule_at, :p_delivery_target, :p_execution_spec_json
                 )";
            let binds = row.binds();
            let named: Vec<(&str, &dyn ToSql)> = binds
                .iter()
                .map(|(name, value)| (*name, value.as_ref() as &dyn ToSql))
                .collect();
            let mut attempt = 0;
            loop {
                attempt += 1;
                match conn.execute_named(sql, &named) {
                    Ok(_) => return Ok(()),
                    // Two first inserts raced; the loser's MERGE now sees the
                    // row and takes the update arm.
                    Err(error)
                        if ora_code(&error) == Some(ORA_UNIQUE) && attempt < MERGE_RETRIES =>
                    {
                        continue;
                    }
                    Err(error) => return Err(backend_error("upsert trigger record", error)),
                }
            }
        })
        .await
    }

    async fn migrate_legacy_delivery_target(
        &self,
        expected: &TriggerRecord,
        migrated_prompt: String,
    ) -> Result<bool, TriggerError> {
        let mut migrated = expected.clone();
        migrated.prompt = migrated_prompt;
        migrated.delivery_target = None;
        migrated.validate()?;
        let Some(expected_target) = expected.delivery_target.as_ref() else {
            return Ok(false);
        };
        let tenant_id = expected.tenant_id.as_str().to_string();
        let trigger_id = expected.trigger_id.to_string();
        let expected_prompt = expected.prompt.clone();
        let expected_target = expected_target.as_str().to_string();
        let new_prompt = migrated.prompt;
        self.run("migrate legacy trigger delivery target", move |conn| {
            let stmt = conn
                .execute_named(
                    "UPDATE trigger_records
                        SET prompt = :p_new_prompt, delivery_target = NULL
                      WHERE tenant_id = :p_tenant_id
                        AND trigger_id = :p_trigger_id
                        AND DBMS_LOB.COMPARE(prompt, :p_expected_prompt) = 0
                        AND delivery_target = :p_expected_target",
                    &[
                        ("p_new_prompt", &clob(&new_prompt)),
                        ("p_tenant_id", &vc(&tenant_id)),
                        ("p_trigger_id", &vc(&trigger_id)),
                        ("p_expected_prompt", &clob(&expected_prompt)),
                        ("p_expected_target", &vc(&expected_target)),
                    ],
                )
                .map_err(|error| backend_error("migrate legacy trigger delivery target", error))?;
            let updated = stmt
                .row_count()
                .map_err(|error| backend_error("migrate legacy trigger delivery target", error))?;
            Ok(updated == 1)
        })
        .await
    }

    async fn get_trigger(
        &self,
        tenant_id: TenantId,
        trigger_id: TriggerId,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_id = trigger_id.to_string();
        self.run("query trigger record", move |conn| {
            select_record(conn, &tenant_id, &trigger_id, false)
        })
        .await
    }

    async fn list_triggers(&self, tenant_id: TenantId) -> Result<Vec<TriggerRecord>, TriggerError> {
        let tenant_id = tenant_id.as_str().to_string();
        self.run("query tenant trigger records", move |conn| {
            query_records(
                conn,
                &format!(
                    "SELECT {TRIGGER_COLUMNS} FROM trigger_records
                      WHERE tenant_id = :p_tenant_id
                      ORDER BY created_at, trigger_id"
                ),
                &[("p_tenant_id", &vc(&tenant_id))],
                "query tenant trigger records",
            )
        })
        .await
    }

    async fn list_scoped_triggers(
        &self,
        tenant_id: TenantId,
        creator_user_id: UserId,
        agent_id: Option<AgentId>,
        project_id: Option<ProjectId>,
        limit: usize,
        excluded_states: &[TriggerState],
    ) -> Result<Vec<TriggerRecord>, TriggerError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(crate::MAX_TRIGGER_LIST_LIMIT) as i64;
        let tenant_id = tenant_id.as_str().to_string();
        let creator_user_id = creator_user_id.as_str().to_string();
        let agent_id = agent_id.map(|id| id.as_str().to_string());
        let project_id = project_id.map(|id| id.as_str().to_string());
        let excluded: Vec<String> = excluded_states
            .iter()
            .map(|state| crate::state_text_codec(*state).to_string())
            .collect();
        self.run("query scoped trigger records", move |conn| {
            let exclusion = if excluded.is_empty() {
                String::new()
            } else {
                let names: Vec<String> = (0..excluded.len()).map(|i| format!(":p_x{i}")).collect();
                format!("AND state NOT IN ({})", names.join(", "))
            };
            let sql = format!(
                "SELECT {TRIGGER_COLUMNS} FROM trigger_records
                  WHERE tenant_id = :p_tenant_id
                    AND creator_user_id = :p_creator_user_id
                    AND DECODE(agent_id, :p_agent_id, 1, 0) = 1
                    AND DECODE(project_id, :p_project_id, 1, 0) = 1
                    {exclusion}
                  ORDER BY created_at, trigger_id
                  FETCH FIRST :p_limit ROWS ONLY"
            );
            let excluded_names: Vec<String> =
                (0..excluded.len()).map(|i| format!("p_x{i}")).collect();
            let excluded_binds: Vec<Vc<'_>> = excluded.iter().map(|s| vc(s)).collect();
            let tenant = vc(&tenant_id);
            let creator = vc(&creator_user_id);
            let agent = vc_opt(agent_id.as_deref());
            let project = vc_opt(project_id.as_deref());
            let mut binds: Vec<(&str, &dyn ToSql)> = vec![
                ("p_tenant_id", &tenant),
                ("p_creator_user_id", &creator),
                ("p_agent_id", &agent),
                ("p_project_id", &project),
                ("p_limit", &limit),
            ];
            for (name, value) in excluded_names.iter().zip(excluded_binds.iter()) {
                binds.push((name.as_str(), value));
            }
            query_records(conn, &sql, &binds, "query scoped trigger records")
        })
        .await
    }

    async fn remove_trigger(
        &self,
        tenant_id: TenantId,
        trigger_id: TriggerId,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_id = trigger_id.to_string();
        self.run("remove trigger record", move |conn| {
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            delete_record(conn, &tenant_id, &trigger_id, "remove trigger record")?;
            Ok(Some(record))
        })
        .await
    }

    async fn remove_scoped_trigger(
        &self,
        tenant_id: TenantId,
        creator_user_id: UserId,
        agent_id: Option<AgentId>,
        project_id: Option<ProjectId>,
        trigger_id: TriggerId,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_id = trigger_id.to_string();
        self.run("remove scoped trigger record", move |conn| {
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            if record.creator_user_id != creator_user_id
                || record.agent_id != agent_id
                || record.project_id != project_id
            {
                return Ok(None);
            }
            delete_record(
                conn,
                &tenant_id,
                &trigger_id,
                "remove scoped trigger record",
            )?;
            Ok(Some(record))
        })
        .await
    }

    async fn set_scoped_trigger_state(
        &self,
        tenant_id: TenantId,
        creator_user_id: UserId,
        agent_id: Option<AgentId>,
        project_id: Option<ProjectId>,
        trigger_id: TriggerId,
        new_state: TriggerState,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        crate::validate_user_settable_trigger_state(new_state)?;
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_id = trigger_id.to_string();
        self.run("set scoped trigger state", move |conn| {
            let Some(current) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            if current.creator_user_id != creator_user_id
                || current.agent_id != agent_id
                || current.project_id != project_id
                || current.state == TriggerState::Completed
            {
                return Ok(None);
            }
            let next_run_at =
                crate::next_run_at_for_state_transition(&current, new_state, Utc::now())?;
            let state = crate::state_text_codec(new_state);
            let next_run_at = fmt_ts(&next_run_at);
            execute(
                conn,
                "UPDATE trigger_records
                    SET state = :p_state, next_run_at = :p_next_run_at
                  WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id",
                &[
                    ("p_state", &vc(state)),
                    ("p_next_run_at", &vc(&next_run_at)),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                ],
                "set scoped trigger state",
            )?;
            select_record(conn, &tenant_id, &trigger_id, false)
        })
        .await
    }

    async fn rename_scoped_trigger(
        &self,
        tenant_id: TenantId,
        creator_user_id: UserId,
        agent_id: Option<AgentId>,
        project_id: Option<ProjectId>,
        trigger_id: TriggerId,
        name: AutomationName,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_id = trigger_id.to_string();
        let creator_user_id = creator_user_id.as_str().to_string();
        let agent_id = agent_id.map(|id| id.as_str().to_string());
        let project_id = project_id.map(|id| id.as_str().to_string());
        let name = name.into_inner();
        self.run("rename scoped trigger", move |conn| {
            let updated = execute(
                conn,
                "UPDATE trigger_records
                    SET name = :p_name
                  WHERE tenant_id = :p_tenant_id
                    AND creator_user_id = :p_creator_user_id
                    AND DECODE(agent_id, :p_agent_id, 1, 0) = 1
                    AND DECODE(project_id, :p_project_id, 1, 0) = 1
                    AND trigger_id = :p_trigger_id",
                &[
                    ("p_name", &vc(&name)),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_creator_user_id", &vc(&creator_user_id)),
                    ("p_agent_id", &vc_opt(agent_id.as_deref())),
                    ("p_project_id", &vc_opt(project_id.as_deref())),
                    ("p_trigger_id", &vc(&trigger_id)),
                ],
                "rename scoped trigger",
            )?;
            if updated == 0 {
                return Ok(None);
            }
            select_record(conn, &tenant_id, &trigger_id, false)
        })
        .await
    }

    async fn list_due_triggers(
        &self,
        now: Timestamp,
        limit: usize,
    ) -> Result<Vec<TriggerRecord>, TriggerError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(crate::MAX_DUE_TRIGGER_POLL_LIMIT) as i64;
        let now = fmt_ts(&now);
        self.run("query due trigger records", move |conn| {
            query_records(
                conn,
                &format!(
                    "SELECT {TRIGGER_COLUMNS} FROM trigger_records
                      WHERE state = :p_state
                        AND next_run_at <= :p_now
                        AND active_fire_slot IS NULL
                        AND active_run_ref IS NULL
                      ORDER BY next_run_at, tenant_id, trigger_id
                      FETCH FIRST :p_limit ROWS ONLY"
                ),
                &[
                    (
                        "p_state",
                        &vc(crate::state_text_codec(TriggerState::Scheduled)),
                    ),
                    ("p_now", &vc(&now)),
                    ("p_limit", &limit),
                ],
                "query due trigger records",
            )
        })
        .await
    }

    async fn list_active_triggers(&self, limit: usize) -> Result<Vec<TriggerRecord>, TriggerError> {
        self.list_active_triggers_after(None, limit).await
    }

    async fn list_active_triggers_after(
        &self,
        after: Option<ActiveTriggerScanCursor>,
        limit: usize,
    ) -> Result<Vec<TriggerRecord>, TriggerError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(crate::MAX_DUE_TRIGGER_POLL_LIMIT) as i64;
        let cursor = after.map(|cursor| {
            (
                fmt_ts(&cursor.active_fire_slot()),
                cursor.tenant_id().as_str().to_string(),
                cursor.trigger_id().to_string(),
            )
        });
        self.run("query active trigger records", move |conn| match cursor {
            Some((slot, tenant_id, trigger_id)) => query_records(
                conn,
                &format!(
                    "SELECT {TRIGGER_COLUMNS} FROM trigger_records
                      WHERE active_fire_slot IS NOT NULL
                        AND (
                          active_fire_slot > :p_slot
                          OR (active_fire_slot = :p_slot AND tenant_id > :p_tenant_id)
                          OR (active_fire_slot = :p_slot AND tenant_id = :p_tenant_id
                              AND trigger_id > :p_trigger_id)
                        )
                      ORDER BY active_fire_slot, tenant_id, trigger_id
                      FETCH FIRST :p_limit ROWS ONLY"
                ),
                &[
                    ("p_slot", &vc(&slot)),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                    ("p_limit", &limit),
                ],
                "query active trigger records",
            ),
            None => query_records(
                conn,
                &format!(
                    "SELECT {TRIGGER_COLUMNS} FROM trigger_records
                      WHERE active_fire_slot IS NOT NULL
                      ORDER BY active_fire_slot, tenant_id, trigger_id
                      FETCH FIRST :p_limit ROWS ONLY"
                ),
                &[("p_limit", &limit)],
                "query active trigger records",
            ),
        })
        .await
    }

    async fn claim_due_fire(
        &self,
        request: ClaimDueFireRequest,
    ) -> Result<ClaimDueFireOutcome, TriggerError> {
        self.run("claim trigger fire", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(ClaimDueFireOutcome::NotFound);
            };
            if record.state != TriggerState::Scheduled
                || record.next_run_at != request.fire_slot
                || request.fire_slot > request.now
            {
                return Ok(ClaimDueFireOutcome::NotDue { record });
            }
            if record.has_active_fire() {
                return Ok(ClaimDueFireOutcome::AlreadyActive {
                    active_fire_slot: record.active_fire_slot,
                    active_run_ref: record.active_run_ref,
                });
            }
            let record = claim_slot(conn, &tenant_id, &trigger_id, request.fire_slot)?;
            upsert_run_history(
                conn,
                &TriggerRunRecord::running(
                    request.tenant_id,
                    request.trigger_id,
                    request.fire_slot,
                    TriggerSourceKind::Schedule,
                    None,
                    request.now,
                ),
            )?;
            prune_run_history(conn, &record.tenant_id, record.trigger_id)?;
            Ok(ClaimDueFireOutcome::Claimed(ClaimedTriggerFire {
                record,
                fire_slot: request.fire_slot,
            }))
        })
        .await
    }

    async fn claim_manual_fire(
        &self,
        request: ClaimManualFireRequest,
    ) -> Result<ClaimDueFireOutcome, TriggerError> {
        self.run("claim manual trigger fire", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(ClaimDueFireOutcome::NotFound);
            };
            if record.state == TriggerState::Paused {
                return Ok(ClaimDueFireOutcome::Paused { record });
            }
            if record.state != TriggerState::Scheduled {
                return Ok(ClaimDueFireOutcome::NotDue { record });
            }
            if record.has_active_fire() {
                return Ok(ClaimDueFireOutcome::AlreadyActive {
                    active_fire_slot: record.active_fire_slot,
                    active_run_ref: record.active_run_ref,
                });
            }
            let record = claim_slot(conn, &tenant_id, &trigger_id, request.now)?;
            upsert_run_history(
                conn,
                &TriggerRunRecord::running(
                    request.tenant_id,
                    request.trigger_id,
                    request.now,
                    TriggerSourceKind::Manual,
                    None,
                    request.now,
                ),
            )?;
            prune_run_history(conn, &record.tenant_id, record.trigger_id)?;
            Ok(ClaimDueFireOutcome::Claimed(ClaimedTriggerFire {
                record,
                fire_slot: request.now,
            }))
        })
        .await
    }

    async fn mark_fire_accepted(
        &self,
        request: FireAcceptedRequest,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        self.run("mark accepted trigger fire", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let (record, source) = match mark_successful_fire_result(
                conn,
                SuccessfulFireResultUpdate {
                    tenant_id: &tenant_id,
                    trigger_id: &trigger_id,
                    fire_slot: request.fire_slot,
                    run_id: request.run_id,
                    result_at: request.submitted_at,
                    operation: "mark accepted trigger fire",
                },
            )? {
                SuccessfulFireResultOutcome::NewlyRecorded { record, source } => (record, source),
                SuccessfulFireResultOutcome::AlreadyRecorded(record) => return Ok(Some(record)),
                SuccessfulFireResultOutcome::NotMatched => return Ok(None),
            };
            let mut run_record = TriggerRunRecord::running(
                request.tenant_id.clone(),
                request.trigger_id,
                request.fire_slot,
                source,
                Some(request.run_id),
                record.last_run_at.unwrap_or(request.submitted_at),
            );
            run_record.thread_id = Some(request.thread_id);
            upsert_run_history(conn, &run_record)?;
            Ok(Some(record))
        })
        .await
    }

    async fn mark_fire_replayed(
        &self,
        request: FireReplayedRequest,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        self.run("mark replayed trigger fire", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let (record, source) = match mark_successful_fire_result(
                conn,
                SuccessfulFireResultUpdate {
                    tenant_id: &tenant_id,
                    trigger_id: &trigger_id,
                    fire_slot: request.fire_slot,
                    run_id: request.original_run_id,
                    result_at: request.replayed_at,
                    operation: "mark replayed trigger fire",
                },
            )? {
                SuccessfulFireResultOutcome::NewlyRecorded { record, source } => (record, source),
                SuccessfulFireResultOutcome::AlreadyRecorded(record) => return Ok(Some(record)),
                SuccessfulFireResultOutcome::NotMatched => return Ok(None),
            };
            let mut run_record = TriggerRunRecord::running(
                request.tenant_id.clone(),
                request.trigger_id,
                request.fire_slot,
                source,
                Some(request.original_run_id),
                record.last_run_at.unwrap_or(request.replayed_at),
            );
            run_record.thread_id = request.thread_id;
            upsert_run_history(conn, &run_record)?;
            Ok(Some(record))
        })
        .await
    }

    async fn mark_fire_retryable_failed(
        &self,
        request: FireRetryableFailedRequest,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        self.run("mark retryable trigger fire failure", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            if record.active_fire_slot != Some(request.fire_slot) {
                return Ok(None);
            }
            reject_failed_result_after_active_run(record.active_run_ref)?;
            let fire_slot = fmt_ts(&request.fire_slot);
            let source = fetch_running_run_source_or_schedule(
                conn,
                &tenant_id,
                &trigger_id,
                &fire_slot,
                "read retryable trigger fire source",
            )?;
            if source == TriggerSourceKind::Schedule
                && matches!(record.schedule, TriggerSchedule::Cron { .. })
                && record.next_run_at > request.fire_slot
            {
                return Err(TriggerError::InvalidRecord {
                    kind: crate::TriggerRecordValidationKind::Other,
                    reason: "retryable fire failure must leave next_run_at at or before the failed fire slot"
                        .to_string(),
                });
            }
            let is_manual = i64::from(source == TriggerSourceKind::Manual);
            let updated = execute(
                conn,
                "UPDATE trigger_records
                    SET last_status = :p_last_status,
                        active_fire_slot = NULL,
                        active_run_ref = NULL
                  WHERE tenant_id = :p_tenant_id
                    AND trigger_id = :p_trigger_id
                    AND active_fire_slot = :p_fire_slot
                    AND active_run_ref IS NULL
                    AND (:p_is_manual = 1 OR next_run_at <= :p_fire_slot)",
                &[
                    (
                        "p_last_status",
                        &vc(crate::status_text_codec(TriggerRunStatus::Error)),
                    ),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                    ("p_fire_slot", &vc(&fire_slot)),
                    ("p_is_manual", &is_manual),
                ],
                "mark retryable trigger fire failure",
            )?;
            let record = require_updated_record(
                conn,
                updated,
                &tenant_id,
                &trigger_id,
                "mark retryable trigger fire failure",
            )?;
            complete_run_history(
                conn,
                RunCompletion {
                    tenant_id: &request.tenant_id,
                    trigger_id: request.trigger_id,
                    fire_slot: request.fire_slot,
                    source,
                    run_id: None,
                    status: TriggerRunHistoryStatus::Error,
                    completed_at: Utc::now(),
                },
            )?;
            Ok(Some(record))
        })
        .await
    }

    async fn mark_fire_permanently_failed(
        &self,
        request: FirePermanentFailedRequest,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        self.run("mark permanent trigger fire failure", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            if record.active_fire_slot != Some(request.fire_slot) {
                return Ok(None);
            }
            reject_failed_result_after_active_run(record.active_run_ref)?;
            let fire_slot = fmt_ts(&request.fire_slot);
            let source = fetch_running_run_source_or_schedule(
                conn,
                &tenant_id,
                &trigger_id,
                &fire_slot,
                "read permanent trigger fire source",
            )?;
            if source == TriggerSourceKind::Schedule {
                reject_non_future_next_run_at(request.fire_slot, request.next_run_at)?;
            }
            let next_run_at = fmt_ts(&request.next_run_at);
            let is_manual = i64::from(source == TriggerSourceKind::Manual);
            let updated = execute(
                conn,
                "UPDATE trigger_records
                    SET last_status = :p_last_status,
                        next_run_at = CASE WHEN :p_is_manual = 1 THEN next_run_at
                                           ELSE :p_next_run_at END,
                        active_fire_slot = NULL,
                        active_run_ref = NULL
                  WHERE tenant_id = :p_tenant_id
                    AND trigger_id = :p_trigger_id
                    AND active_fire_slot = :p_fire_slot
                    AND active_run_ref IS NULL",
                &[
                    (
                        "p_last_status",
                        &vc(crate::status_text_codec(TriggerRunStatus::Error)),
                    ),
                    ("p_is_manual", &is_manual),
                    ("p_next_run_at", &vc(&next_run_at)),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                    ("p_fire_slot", &vc(&fire_slot)),
                ],
                "mark permanent trigger fire failure",
            )?;
            let record = require_updated_record(
                conn,
                updated,
                &tenant_id,
                &trigger_id,
                "mark permanent trigger fire failure",
            )?;
            complete_run_history(
                conn,
                RunCompletion {
                    tenant_id: &request.tenant_id,
                    trigger_id: request.trigger_id,
                    fire_slot: request.fire_slot,
                    source,
                    run_id: None,
                    status: TriggerRunHistoryStatus::Error,
                    completed_at: Utc::now(),
                },
            )?;
            Ok(Some(record))
        })
        .await
    }

    async fn mark_fire_terminally_failed(
        &self,
        request: FireTerminalFailedRequest,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        self.run("mark terminal trigger fire failure", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let Some(record) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            if record.active_fire_slot != Some(request.fire_slot) {
                return Ok(None);
            }
            reject_failed_result_after_active_run(record.active_run_ref)?;
            let fire_slot = fmt_ts(&request.fire_slot);
            let source = fetch_running_run_source_or_schedule(
                conn,
                &tenant_id,
                &trigger_id,
                &fire_slot,
                "read terminal trigger fire source",
            )?;
            let is_manual = i64::from(source == TriggerSourceKind::Manual);
            let updated = execute(
                conn,
                "UPDATE trigger_records
                    SET state = CASE WHEN :p_is_manual = 1 THEN state ELSE :p_completed END,
                        last_status = :p_last_status,
                        active_fire_slot = NULL,
                        active_run_ref = NULL
                  WHERE tenant_id = :p_tenant_id
                    AND trigger_id = :p_trigger_id
                    AND active_fire_slot = :p_fire_slot
                    AND active_run_ref IS NULL",
                &[
                    ("p_is_manual", &is_manual),
                    (
                        "p_completed",
                        &vc(crate::state_text_codec(TriggerState::Completed)),
                    ),
                    (
                        "p_last_status",
                        &vc(crate::status_text_codec(TriggerRunStatus::Error)),
                    ),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                    ("p_fire_slot", &vc(&fire_slot)),
                ],
                "mark terminal trigger fire failure",
            )?;
            if updated == 0 {
                return Ok(None);
            }
            let record = require_updated_record(
                conn,
                updated,
                &tenant_id,
                &trigger_id,
                "mark terminal trigger fire failure",
            )?;
            complete_run_history(
                conn,
                RunCompletion {
                    tenant_id: &request.tenant_id,
                    trigger_id: request.trigger_id,
                    fire_slot: request.fire_slot,
                    source,
                    run_id: None,
                    status: TriggerRunHistoryStatus::Error,
                    completed_at: Utc::now(),
                },
            )?;
            Ok(Some(record))
        })
        .await
    }

    async fn clear_active_fire(
        &self,
        request: ClearActiveFireRequest,
    ) -> Result<Option<TriggerRecord>, TriggerError> {
        self.run("clear active trigger fire", move |conn| {
            let tenant_id = request.tenant_id.as_str().to_string();
            let trigger_id = request.trigger_id.to_string();
            let Some(current) = select_record(conn, &tenant_id, &trigger_id, true)? else {
                return Ok(None);
            };
            if current.active_fire_slot != Some(request.fire_slot)
                || current.active_run_ref != Some(request.run_id)
            {
                return Ok(None);
            }
            let fire_slot = fmt_ts(&request.fire_slot);
            let source = fetch_running_run_source_or_schedule(
                conn,
                &tenant_id,
                &trigger_id,
                &fire_slot,
                "read clearing trigger fire source",
            )?;
            // Manual completion must not consume a once trigger or alter cadence.
            let next_slot = if source == TriggerSourceKind::Schedule {
                current.schedule.next_slot_after(request.fire_slot)?
            } else {
                Some(current.next_run_at)
            };
            let new_state = if next_slot.is_none() {
                crate::state_text_codec(TriggerState::Completed)
            } else {
                crate::state_text_codec(current.state)
            };
            let run_id = request.run_id.to_string();
            let updated = execute(
                conn,
                "UPDATE trigger_records
                    SET active_fire_slot = NULL,
                        active_run_ref = NULL,
                        state = :p_state
                  WHERE tenant_id = :p_tenant_id
                    AND trigger_id = :p_trigger_id
                    AND active_fire_slot = :p_fire_slot
                    AND active_run_ref = :p_run_id",
                &[
                    ("p_state", &vc(new_state)),
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                    ("p_fire_slot", &vc(&fire_slot)),
                    ("p_run_id", &vc(&run_id)),
                ],
                "clear active trigger fire",
            )?;
            if updated == 0 {
                return Ok(None);
            }
            complete_run_history(
                conn,
                RunCompletion {
                    tenant_id: &request.tenant_id,
                    trigger_id: request.trigger_id,
                    fire_slot: request.fire_slot,
                    source,
                    run_id: Some(request.run_id),
                    status: request.status,
                    completed_at: Utc::now(),
                },
            )?;
            require_updated_record(
                conn,
                updated,
                &tenant_id,
                &trigger_id,
                "clear active trigger fire",
            )
            .map(Some)
        })
        .await
    }

    async fn find_trigger_run_by_thread_id(
        &self,
        tenant_id: TenantId,
        thread_id: &crate::ThreadId,
    ) -> Result<Option<(TriggerRecord, TriggerRunRecord)>, TriggerError> {
        let tenant_id = tenant_id.as_str().to_string();
        let thread_id = thread_id.as_str().to_string();
        self.run("query trigger run by thread_id", move |conn| {
            let rows = query_rows(
                conn,
                &format!(
                    "SELECT {TRIGGER_RUN_COLUMNS} FROM trigger_run_history
                      WHERE tenant_id = :p_tenant_id AND thread_id = :p_thread_id
                      FETCH FIRST 1 ROWS ONLY"
                ),
                &[
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_thread_id", &vc(&thread_id)),
                ],
                "query trigger run by thread_id",
            )?;
            let Some(run_row) = rows.first() else {
                return Ok(None);
            };
            let run = row_to_run_record(run_row)?;
            let trigger_id = run.trigger_id.to_string();
            Ok(select_record(conn, &tenant_id, &trigger_id, false)?.map(|record| (record, run)))
        })
        .await
    }

    async fn list_trigger_run_history(
        &self,
        tenant_id: TenantId,
        trigger_id: TriggerId,
        limit: usize,
    ) -> Result<Vec<TriggerRunRecord>, TriggerError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(crate::MAX_TRIGGER_RUN_HISTORY_LIMIT) as i64;
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_id = trigger_id.to_string();
        self.run("query trigger run history", move |conn| {
            let rows = query_rows(
                conn,
                &format!(
                    "SELECT {TRIGGER_RUN_COLUMNS} FROM trigger_run_history
                      WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id
                      ORDER BY fire_slot DESC, source
                      FETCH FIRST :p_limit ROWS ONLY"
                ),
                &[
                    ("p_tenant_id", &vc(&tenant_id)),
                    ("p_trigger_id", &vc(&trigger_id)),
                    ("p_limit", &limit),
                ],
                "query trigger run history",
            )?;
            rows.iter().map(row_to_run_record).collect()
        })
        .await
    }

    async fn list_trigger_run_history_batch(
        &self,
        tenant_id: TenantId,
        trigger_ids: &[TriggerId],
        limit: usize,
    ) -> Result<HashMap<TriggerId, Vec<TriggerRunRecord>>, TriggerError> {
        if limit == 0 || trigger_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let limit = limit.min(crate::MAX_TRIGGER_RUN_HISTORY_LIMIT) as i64;
        let tenant_id = tenant_id.as_str().to_string();
        let trigger_ids: Vec<String> = trigger_ids.iter().map(ToString::to_string).collect();
        self.run("query trigger run history batch", move |conn| {
            let mut runs_by_trigger: HashMap<TriggerId, Vec<TriggerRunRecord>> =
                HashMap::with_capacity(trigger_ids.len());
            for chunk in trigger_ids.chunks(MAX_IN_LIST) {
                let names: Vec<String> = (0..chunk.len()).map(|i| format!("p_t{i}")).collect();
                let placeholders: Vec<String> =
                    names.iter().map(|name| format!(":{name}")).collect();
                let sql = format!(
                    "SELECT {TRIGGER_RUN_COLUMNS} FROM (
                         SELECT {TRIGGER_RUN_COLUMNS},
                                ROW_NUMBER() OVER (
                                    PARTITION BY trigger_id ORDER BY fire_slot DESC, source
                                ) AS row_rank
                           FROM trigger_run_history
                          WHERE tenant_id = :p_tenant_id AND trigger_id IN ({})
                     )
                     WHERE row_rank <= :p_limit
                     ORDER BY trigger_id, fire_slot DESC, source",
                    placeholders.join(", ")
                );
                let tenant = vc(&tenant_id);
                let ids: Vec<Vc<'_>> = chunk.iter().map(|id| vc(id)).collect();
                let mut binds: Vec<(&str, &dyn ToSql)> =
                    vec![("p_tenant_id", &tenant), ("p_limit", &limit)];
                for (name, value) in names.iter().zip(ids.iter()) {
                    binds.push((name.as_str(), value));
                }
                for row in query_rows(conn, &sql, &binds, "query trigger run history batch")? {
                    let run = row_to_run_record(&row)?;
                    runs_by_trigger.entry(run.trigger_id).or_default().push(run);
                }
            }
            Ok(runs_by_trigger)
        })
        .await
    }
}

// ---------------------------------------------------------------------------
// Blocking helpers (run inside `OracleTriggerRepository::run`).
// ---------------------------------------------------------------------------

fn select_record(
    conn: &Connection,
    tenant_id: &str,
    trigger_id: &str,
    for_update: bool,
) -> Result<Option<TriggerRecord>, TriggerError> {
    let lock = if for_update { " FOR UPDATE" } else { "" };
    let operation = if for_update {
        "lock trigger record"
    } else {
        "query trigger record"
    };
    let rows = query_rows(
        conn,
        &format!(
            "SELECT {TRIGGER_COLUMNS} FROM trigger_records
              WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id{lock}"
        ),
        &[
            ("p_tenant_id", &vc(tenant_id)),
            ("p_trigger_id", &vc(trigger_id)),
        ],
        operation,
    )?;
    rows.first().map(row_to_record).transpose()
}

fn delete_record(
    conn: &Connection,
    tenant_id: &str,
    trigger_id: &str,
    operation: &'static str,
) -> Result<u64, TriggerError> {
    execute(
        conn,
        "DELETE FROM trigger_records WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id",
        &[
            ("p_tenant_id", &vc(tenant_id)),
            ("p_trigger_id", &vc(trigger_id)),
        ],
        operation,
    )
}

fn claim_slot(
    conn: &Connection,
    tenant_id: &str,
    trigger_id: &str,
    fire_slot: Timestamp,
) -> Result<TriggerRecord, TriggerError> {
    let fire_slot = fmt_ts(&fire_slot);
    let updated = execute(
        conn,
        "UPDATE trigger_records
            SET active_fire_slot = :p_fire_slot, active_run_ref = NULL
          WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id",
        &[
            ("p_fire_slot", &vc(&fire_slot)),
            ("p_tenant_id", &vc(tenant_id)),
            ("p_trigger_id", &vc(trigger_id)),
        ],
        "claim trigger fire",
    )?;
    require_updated_record(conn, updated, tenant_id, trigger_id, "claim trigger fire")
}

/// Re-read a row the caller just updated under its own lock. Zero rows
/// updated, or a vanished row, is a backend invariant break: the caller holds
/// `FOR UPDATE` on it.
fn require_updated_record(
    conn: &Connection,
    updated: u64,
    tenant_id: &str,
    trigger_id: &str,
    operation: &'static str,
) -> Result<TriggerRecord, TriggerError> {
    if updated == 0 {
        return Err(TriggerError::Backend {
            reason: format!("{operation}: locked trigger record did not match the update"),
        });
    }
    select_record(conn, tenant_id, trigger_id, false)?.ok_or_else(|| TriggerError::Backend {
        reason: format!("{operation}: locked trigger record disappeared"),
    })
}

fn fetch_running_run_source_or_schedule(
    conn: &Connection,
    tenant_id: &str,
    trigger_id: &str,
    fire_slot: &str,
    operation: &'static str,
) -> Result<TriggerSourceKind, TriggerError> {
    let rows = query_rows(
        conn,
        "SELECT source FROM trigger_run_history
          WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id
            AND fire_slot = :p_fire_slot AND status = :p_status
          ORDER BY submitted_at DESC, source DESC
          FETCH FIRST 1 ROWS ONLY",
        &[
            ("p_tenant_id", &vc(tenant_id)),
            ("p_trigger_id", &vc(trigger_id)),
            ("p_fire_slot", &vc(fire_slot)),
            (
                "p_status",
                &vc(trigger_run_history_status_text(
                    TriggerRunHistoryStatus::Running,
                )),
            ),
        ],
        operation,
    )?;
    let source = rows
        .first()
        .map(|row| required_text(row, "source"))
        .transpose()?
        .map(|value| crate::parse_source_kind_codec(&value))
        .transpose()?;
    // silent-ok: settlement and recovery may encounter legacy active-fire
    // state without a matching Running history row; scheduled semantics are
    // the conservative compatibility default for that missing provenance.
    Ok(source.unwrap_or(TriggerSourceKind::Schedule))
}

struct SuccessfulFireResultUpdate<'a> {
    tenant_id: &'a str,
    trigger_id: &'a str,
    fire_slot: Timestamp,
    run_id: TurnRunId,
    result_at: Timestamp,
    operation: &'static str,
}

enum SuccessfulFireResultOutcome {
    NewlyRecorded {
        record: TriggerRecord,
        source: TriggerSourceKind,
    },
    AlreadyRecorded(TriggerRecord),
    NotMatched,
}

fn mark_successful_fire_result(
    conn: &Connection,
    update: SuccessfulFireResultUpdate<'_>,
) -> Result<SuccessfulFireResultOutcome, TriggerError> {
    let Some(current) = select_record(conn, update.tenant_id, update.trigger_id, true)? else {
        return Ok(SuccessfulFireResultOutcome::NotMatched);
    };
    if current.active_fire_slot != Some(update.fire_slot) {
        return Ok(SuccessfulFireResultOutcome::NotMatched);
    }
    if let Some(active_run_ref) = current.active_run_ref {
        reject_run_ref_rewrite(active_run_ref, update.run_id)?;
        return Ok(SuccessfulFireResultOutcome::AlreadyRecorded(current));
    }
    let fire_slot = fmt_ts(&update.fire_slot);
    let source = fetch_running_run_source_or_schedule(
        conn,
        update.tenant_id,
        update.trigger_id,
        &fire_slot,
        "read claimed trigger fire source",
    )?;
    let next_run_at = if source == TriggerSourceKind::Schedule {
        current.schedule.next_slot_after(update.fire_slot)?
    } else {
        None
    };
    if let Some(next) = next_run_at {
        reject_non_future_next_run_at(update.fire_slot, next)?;
    }
    let result_at = fmt_ts(&update.result_at);
    let next_run_at = next_run_at.as_ref().map(fmt_ts);
    let active_run_ref = update.run_id.to_string();
    let updated = execute(
        conn,
        "UPDATE trigger_records
            SET last_run_at = :p_result_at,
                last_fired_slot = :p_fire_slot,
                last_status = :p_last_status,
                next_run_at = COALESCE(:p_next_run_at, next_run_at),
                active_fire_slot = :p_fire_slot,
                active_run_ref = :p_active_run_ref
          WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id",
        &[
            ("p_result_at", &vc(&result_at)),
            ("p_fire_slot", &vc(&fire_slot)),
            (
                "p_last_status",
                &vc(crate::status_text_codec(TriggerRunStatus::Ok)),
            ),
            ("p_next_run_at", &vc_opt(next_run_at.as_deref())),
            ("p_active_run_ref", &vc(&active_run_ref)),
            ("p_tenant_id", &vc(update.tenant_id)),
            ("p_trigger_id", &vc(update.trigger_id)),
        ],
        update.operation,
    )?;
    let record = require_updated_record(
        conn,
        updated,
        update.tenant_id,
        update.trigger_id,
        update.operation,
    )?;
    Ok(SuccessfulFireResultOutcome::NewlyRecorded { record, source })
}

fn upsert_run_history(conn: &Connection, run: &TriggerRunRecord) -> Result<(), TriggerError> {
    let tenant_id = run.tenant_id.as_str();
    let trigger_id = run.trigger_id.to_string();
    let fire_slot = fmt_ts(&run.fire_slot);
    let source = crate::source_kind_text_codec(run.source);
    let run_id = run.run_id.as_ref().map(ToString::to_string);
    let thread_id = run.thread_id.as_ref().map(|thread| thread.as_str());
    let status = trigger_run_history_status_text(run.status);
    let submitted_at = fmt_ts(&run.submitted_at);
    let completed_at = run.completed_at.as_ref().map(fmt_ts);
    if run.status == TriggerRunHistoryStatus::Running {
        execute(
            conn,
            "UPDATE trigger_run_history
                SET status = :p_error, completed_at = COALESCE(completed_at, :p_submitted_at)
              WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id
                AND fire_slot = :p_fire_slot AND source != :p_source AND status = :p_running",
            &[
                (
                    "p_error",
                    &vc(trigger_run_history_status_text(
                        TriggerRunHistoryStatus::Error,
                    )),
                ),
                ("p_submitted_at", &vc(&submitted_at)),
                ("p_tenant_id", &vc(tenant_id)),
                ("p_trigger_id", &vc(&trigger_id)),
                ("p_fire_slot", &vc(&fire_slot)),
                ("p_source", &vc(source)),
                (
                    "p_running",
                    &vc(trigger_run_history_status_text(
                        TriggerRunHistoryStatus::Running,
                    )),
                ),
            ],
            "retire stale trigger run source",
        )?;
    }
    merge_run_history(
        conn,
        "MERGE INTO trigger_run_history t
         USING (SELECT :p_tenant_id AS tenant_id, :p_trigger_id AS trigger_id,
                       :p_fire_slot AS fire_slot, :p_source AS source FROM dual) s
            ON (t.tenant_id = s.tenant_id AND t.trigger_id = s.trigger_id
                AND t.fire_slot = s.fire_slot AND t.source = s.source)
          WHEN MATCHED THEN UPDATE SET
               run_id = :p_run_id,
               thread_id = COALESCE(:p_thread_id, t.thread_id),
               status = :p_status,
               submitted_at = :p_submitted_at,
               completed_at = :p_completed_at
          WHEN NOT MATCHED THEN INSERT (
               tenant_id, trigger_id, fire_slot, source, run_id, thread_id, status,
               submitted_at, completed_at
          ) VALUES (
               :p_tenant_id, :p_trigger_id, :p_fire_slot, :p_source, :p_run_id, :p_thread_id,
               :p_status, :p_submitted_at, :p_completed_at
          )",
        &[
            ("p_tenant_id", &vc(tenant_id)),
            ("p_trigger_id", &vc(&trigger_id)),
            ("p_fire_slot", &vc(&fire_slot)),
            ("p_source", &vc(source)),
            ("p_run_id", &vc_opt(run_id.as_deref())),
            ("p_thread_id", &vc_opt(thread_id)),
            ("p_status", &vc(status)),
            ("p_submitted_at", &vc(&submitted_at)),
            ("p_completed_at", &vc_opt(completed_at.as_deref())),
        ],
        "upsert trigger run history",
    )
}

struct RunCompletion<'a> {
    tenant_id: &'a TenantId,
    trigger_id: TriggerId,
    fire_slot: Timestamp,
    source: TriggerSourceKind,
    run_id: Option<TurnRunId>,
    status: TriggerRunHistoryStatus,
    completed_at: Timestamp,
}

fn complete_run_history(conn: &Connection, run: RunCompletion<'_>) -> Result<(), TriggerError> {
    let trigger_id = run.trigger_id.to_string();
    let fire_slot = fmt_ts(&run.fire_slot);
    let source = crate::source_kind_text_codec(run.source);
    let run_id = run.run_id.as_ref().map(ToString::to_string);
    let status = trigger_run_history_status_text(run.status);
    let completed_at = fmt_ts(&run.completed_at);
    merge_run_history(
        conn,
        "MERGE INTO trigger_run_history t
         USING (SELECT :p_tenant_id AS tenant_id, :p_trigger_id AS trigger_id,
                       :p_fire_slot AS fire_slot, :p_source AS source FROM dual) s
            ON (t.tenant_id = s.tenant_id AND t.trigger_id = s.trigger_id
                AND t.fire_slot = s.fire_slot AND t.source = s.source)
          WHEN MATCHED THEN UPDATE SET
               run_id = COALESCE(t.run_id, :p_run_id),
               status = :p_status,
               completed_at = :p_completed_at
          WHEN NOT MATCHED THEN INSERT (
               tenant_id, trigger_id, fire_slot, source, run_id, thread_id, status,
               submitted_at, completed_at
          ) VALUES (
               :p_tenant_id, :p_trigger_id, :p_fire_slot, :p_source, :p_run_id, NULL,
               :p_status, :p_completed_at, :p_completed_at
          )",
        &[
            ("p_tenant_id", &vc(run.tenant_id.as_str())),
            ("p_trigger_id", &vc(&trigger_id)),
            ("p_fire_slot", &vc(&fire_slot)),
            ("p_source", &vc(source)),
            ("p_run_id", &vc_opt(run_id.as_deref())),
            ("p_status", &vc(status)),
            ("p_completed_at", &vc(&completed_at)),
        ],
        "complete trigger run history",
    )?;
    // Completion normally updates the claim row, but recovery may insert a
    // missing row. Keep pruning on that conservative compatibility path.
    prune_run_history(conn, run.tenant_id, run.trigger_id)
}

fn merge_run_history(
    conn: &Connection,
    sql: &str,
    binds: &[(&str, &dyn ToSql)],
    operation: &'static str,
) -> Result<(), TriggerError> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match conn.execute_named(sql, binds) {
            Ok(_) => return Ok(()),
            Err(error) if ora_code(&error) == Some(ORA_UNIQUE) && attempt < MERGE_RETRIES => {
                continue;
            }
            Err(error) => return Err(backend_error(operation, error)),
        }
    }
}

fn prune_run_history(
    conn: &Connection,
    tenant_id: &TenantId,
    trigger_id: TriggerId,
) -> Result<(), TriggerError> {
    let retention_limit = crate::MAX_TRIGGER_RUN_HISTORY_RETAINED as i64;
    let trigger_id = trigger_id.to_string();
    execute(
        conn,
        "DELETE FROM trigger_run_history
          WHERE tenant_id = :p_tenant_id
            AND trigger_id = :p_trigger_id
            AND (fire_slot, source) NOT IN (
                SELECT fire_slot, source FROM (
                    SELECT fire_slot, source
                      FROM trigger_run_history
                     WHERE tenant_id = :p_tenant_id AND trigger_id = :p_trigger_id
                     ORDER BY CASE WHEN status = :p_running THEN 0 ELSE 1 END,
                              fire_slot DESC,
                              source
                     FETCH FIRST :p_limit ROWS ONLY
                )
            )",
        &[
            ("p_tenant_id", &vc(tenant_id.as_str())),
            ("p_trigger_id", &vc(&trigger_id)),
            (
                "p_running",
                &vc(trigger_run_history_status_text(
                    TriggerRunHistoryStatus::Running,
                )),
            ),
            ("p_limit", &retention_limit),
        ],
        "prune trigger run history",
    )?;
    Ok(())
}

fn execute(
    conn: &Connection,
    sql: &str,
    binds: &[(&str, &dyn ToSql)],
    operation: &'static str,
) -> Result<u64, TriggerError> {
    conn.execute_named(sql, binds)
        .and_then(|stmt| stmt.row_count())
        .map_err(|error| backend_error(operation, error))
}

fn query_rows(
    conn: &Connection,
    sql: &str,
    binds: &[(&str, &dyn ToSql)],
    operation: &'static str,
) -> Result<Vec<Row>, TriggerError> {
    conn.query_named(sql, binds)
        .map_err(|error| backend_error(operation, error))?
        .map(|row| row.map_err(|error| backend_error(operation, error)))
        .collect()
}

fn query_records(
    conn: &Connection,
    sql: &str,
    binds: &[(&str, &dyn ToSql)],
    operation: &'static str,
) -> Result<Vec<TriggerRecord>, TriggerError> {
    query_rows(conn, sql, binds, operation)?
        .iter()
        .map(row_to_record)
        .collect()
}

// ---------------------------------------------------------------------------
// Row codecs.
// ---------------------------------------------------------------------------

/// Owned column values for one `trigger_records` upsert, built on the async
/// side so the blocking closure only binds.
struct TriggerRow {
    trigger_id: String,
    tenant_id: String,
    creator_user_id: String,
    agent_id: Option<String>,
    project_id: Option<String>,
    name: String,
    source: &'static str,
    schedule_expression: String,
    schedule_timezone: String,
    schedule_kind: &'static str,
    prompt: String,
    state: &'static str,
    next_run_at: String,
    last_run_at: Option<String>,
    last_fired_slot: Option<String>,
    last_status: Option<&'static str>,
    active_fire_slot: Option<String>,
    active_run_ref: Option<String>,
    created_at: String,
    schedule_at: Option<String>,
    delivery_target: Option<String>,
    execution_spec_json: Option<String>,
}

impl TriggerRow {
    fn from_record(record: &TriggerRecord) -> Result<Self, TriggerError> {
        let (schedule_kind, schedule_expression, schedule_at) = record.schedule.to_storage();
        Ok(Self {
            trigger_id: record.trigger_id.to_string(),
            tenant_id: record.tenant_id.as_str().to_string(),
            creator_user_id: record.creator_user_id.as_str().to_string(),
            agent_id: record.agent_id.as_ref().map(|id| id.as_str().to_string()),
            project_id: record.project_id.as_ref().map(|id| id.as_str().to_string()),
            name: record.name.clone(),
            source: crate::source_kind_text_codec(record.source),
            schedule_expression: schedule_expression.to_string(),
            schedule_timezone: record.schedule.timezone_text().to_string(),
            schedule_kind,
            prompt: record.prompt.clone(),
            state: crate::state_text_codec(record.state),
            next_run_at: fmt_ts(&record.next_run_at),
            last_run_at: record.last_run_at.as_ref().map(fmt_ts),
            last_fired_slot: record.last_fired_slot.as_ref().map(fmt_ts),
            last_status: record.last_status.map(crate::status_text_codec),
            active_fire_slot: record.active_fire_slot.as_ref().map(fmt_ts),
            active_run_ref: record.active_run_ref.as_ref().map(ToString::to_string),
            created_at: fmt_ts(&record.created_at),
            schedule_at,
            // Retired routing column: still written so the boot migration can
            // clear pre-removal rows by upserting `delivery_target: None`.
            delivery_target: record
                .delivery_target
                .as_ref()
                .map(|target| target.as_str().to_string()),
            execution_spec_json: record
                .execution_spec
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| invalid_record("execution_spec_json", error.to_string()))?,
        })
    }

    fn binds(&self) -> Vec<(&'static str, Box<dyn ToSql + '_>)> {
        vec![
            ("p_trigger_id", Box::new(vc(&self.trigger_id))),
            ("p_tenant_id", Box::new(vc(&self.tenant_id))),
            ("p_creator_user_id", Box::new(vc(&self.creator_user_id))),
            ("p_agent_id", Box::new(vc_opt(self.agent_id.as_deref()))),
            ("p_project_id", Box::new(vc_opt(self.project_id.as_deref()))),
            ("p_name", Box::new(vc(&self.name))),
            ("p_source", Box::new(vc(self.source))),
            (
                "p_schedule_expression",
                Box::new(vc(&self.schedule_expression)),
            ),
            ("p_schedule_timezone", Box::new(vc(&self.schedule_timezone))),
            ("p_schedule_kind", Box::new(vc(self.schedule_kind))),
            ("p_prompt", Box::new(clob(&self.prompt))),
            ("p_state", Box::new(vc(self.state))),
            ("p_next_run_at", Box::new(vc(&self.next_run_at))),
            (
                "p_last_run_at",
                Box::new(vc_opt(self.last_run_at.as_deref())),
            ),
            (
                "p_last_fired_slot",
                Box::new(vc_opt(self.last_fired_slot.as_deref())),
            ),
            ("p_last_status", Box::new(vc_opt(self.last_status))),
            (
                "p_active_fire_slot",
                Box::new(vc_opt(self.active_fire_slot.as_deref())),
            ),
            (
                "p_active_run_ref",
                Box::new(vc_opt(self.active_run_ref.as_deref())),
            ),
            ("p_created_at", Box::new(vc(&self.created_at))),
            (
                "p_schedule_at",
                Box::new(vc_opt(self.schedule_at.as_deref())),
            ),
            (
                "p_delivery_target",
                Box::new(vc_opt(self.delivery_target.as_deref())),
            ),
            (
                "p_execution_spec_json",
                Box::new(clob_opt(self.execution_spec_json.as_deref())),
            ),
        ]
    }
}

fn row_to_run_record(row: &Row) -> Result<TriggerRunRecord, TriggerError> {
    let tenant_id = TenantId::new(required_text(row, "tenant_id")?)
        .map_err(|error| invalid_record("tenant_id", error.to_string()))?;
    let trigger_id = TriggerId::parse(&required_text(row, "trigger_id")?)?;
    let fire_slot = parse_timestamp(&required_text(row, "fire_slot")?, "fire_slot")?;
    let source = crate::parse_source_kind_codec(&required_text(row, "source")?)?;
    let run_id = optional_text(row, "run_id")?
        .map(|value| parse_turn_run_id_with_field(&value, "run_id"))
        .transpose()?;
    let thread_id = optional_text(row, "thread_id")?
        .map(|value| {
            ThreadId::new(value).map_err(|error| invalid_record("thread_id", error.to_string()))
        })
        .transpose()?;
    let status = crate::parse_run_history_status_codec(&required_text(row, "status")?)?;
    let submitted_at = parse_timestamp(&required_text(row, "submitted_at")?, "submitted_at")?;
    let completed_at = optional_text(row, "completed_at")?
        .map(|value| parse_timestamp(&value, "completed_at"))
        .transpose()?;
    Ok(TriggerRunRecord {
        tenant_id,
        trigger_id,
        fire_slot,
        source,
        run_id,
        thread_id,
        status,
        submitted_at,
        completed_at,
    })
}

fn row_to_record(row: &Row) -> Result<TriggerRecord, TriggerError> {
    let trigger_id = TriggerId::parse(&required_text(row, "trigger_id")?)?;
    let tenant_id = TenantId::new(required_text(row, "tenant_id")?)
        .map_err(|error| invalid_record("tenant_id", error.to_string()))?;
    let creator_user_id = UserId::new(required_text(row, "creator_user_id")?)
        .map_err(|error| invalid_record("creator_user_id", error.to_string()))?;
    let agent_id = optional_text(row, "agent_id")?
        .map(|value| {
            AgentId::new(value).map_err(|error| invalid_record("agent_id", error.to_string()))
        })
        .transpose()?;
    let project_id = optional_text(row, "project_id")?
        .map(|value| {
            ProjectId::new(value).map_err(|error| invalid_record("project_id", error.to_string()))
        })
        .transpose()?;
    let schedule_at = optional_text(row, "schedule_at")?;
    // One-shot schedules store an empty expression, which Oracle keeps as NULL.
    let schedule_expression = optional_text(row, "schedule_expression")?.unwrap_or_default();
    let schedule = TriggerSchedule::from_storage(
        &required_text(row, "schedule_kind")?,
        &schedule_expression,
        schedule_at.as_deref(),
        &required_text(row, "schedule_timezone")?,
    )?;
    let last_run_at = optional_text(row, "last_run_at")?
        .map(|value| parse_timestamp(&value, "last_run_at"))
        .transpose()?;
    let last_fired_slot = optional_text(row, "last_fired_slot")?
        .map(|value| parse_timestamp(&value, "last_fired_slot"))
        .transpose()?;
    let last_status = optional_text(row, "last_status")?
        .map(|value| crate::parse_run_status_codec(&value))
        .transpose()?;
    let active_fire_slot = optional_text(row, "active_fire_slot")?
        .map(|value| parse_timestamp(&value, "active_fire_slot"))
        .transpose()?;
    let active_run_ref = optional_text(row, "active_run_ref")?
        .map(|value| parse_turn_run_id_with_field(&value, "active_run_ref"))
        .transpose()?;
    let delivery_target = optional_text(row, "delivery_target")?
        .map(crate::decode_legacy_delivery_target)
        .transpose()?;
    let execution_spec = optional_text(row, "execution_spec_json")?
        .map(|value| {
            serde_json::from_str(&value)
                .map_err(|error| invalid_record("execution_spec_json", error.to_string()))
        })
        .transpose()?;

    let record = TriggerRecord {
        trigger_id,
        tenant_id,
        creator_user_id,
        agent_id,
        project_id,
        name: required_text(row, "name")?,
        source: crate::parse_source_kind_codec(&required_text(row, "source")?)?,
        schedule,
        prompt: required_text(row, "prompt")?,
        execution_spec,
        delivery_target,
        state: crate::parse_state_codec(&required_text(row, "state")?)?,
        next_run_at: parse_timestamp(&required_text(row, "next_run_at")?, "next_run_at")?,
        last_run_at,
        last_fired_slot,
        last_status,
        active_fire_slot,
        active_run_ref,
        created_at: parse_timestamp(&required_text(row, "created_at")?, "created_at")?,
    };
    record.validate()?;
    Ok(record)
}

fn required_text(row: &Row, field: &str) -> Result<String, TriggerError> {
    optional_text(row, field)?.ok_or_else(|| invalid_record(field, "unexpected NULL"))
}

fn optional_text(row: &Row, field: &str) -> Result<Option<String>, TriggerError> {
    row.get::<&str, Option<String>>(field)
        .map_err(|error| backend_error(&format!("read trigger field {field}"), error))
}

fn parse_timestamp(value: &str, field: &str) -> Result<Timestamp, TriggerError> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|error| invalid_record(field, error.to_string()))
}

fn parse_turn_run_id_with_field(value: &str, field: &str) -> Result<TurnRunId, TriggerError> {
    TurnRunId::parse(value).map_err(|error| invalid_record(field, error.to_string()))
}

fn fmt_ts(value: &Timestamp) -> String {
    value.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn invalid_record(field: &str, reason: impl Into<String>) -> TriggerError {
    TriggerError::InvalidRecord {
        kind: crate::TriggerRecordValidationKind::Other,
        reason: format!("{field}: {}", reason.into()),
    }
}

fn backend_error(operation: &str, error: impl std::fmt::Display) -> TriggerError {
    TriggerError::Backend {
        reason: format!("{operation}: {error}"),
    }
}

fn ora_code(error: &oracle::Error) -> Option<i32> {
    error.db_error().map(|db| db.code())
}

// ---------------------------------------------------------------------------
// Bind types.
// ---------------------------------------------------------------------------

/// A `VARCHAR2` bind. The driver binds Rust strings as `NVARCHAR2`, which
/// forces Oracle to convert the `VARCHAR2` *column* and skip its index.
struct Vc<'a>(Option<&'a str>);

fn vc(value: &str) -> Vc<'_> {
    Vc(Some(value))
}

fn vc_opt(value: Option<&str>) -> Vc<'_> {
    Vc(value)
}

impl ToSql for Vc<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(OracleType::Varchar2(
            self.0.map_or(1, |value| value.len().max(1)) as u32,
        ))
    }

    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        match self.0 {
            Some(value) => val.set(&value),
            None => val.set_null(),
        }
    }
}

/// A `CLOB` bind for prompts and execution specs (both may exceed the
/// 4000-byte `VARCHAR2` ceiling).
struct Clob<'a>(Option<&'a str>);

fn clob(value: &str) -> Clob<'_> {
    Clob(Some(value))
}

fn clob_opt(value: Option<&str>) -> Clob<'_> {
    Clob(value)
}

impl ToSql for Clob<'_> {
    fn oratype(&self, _conn: &Connection) -> oracle::Result<OracleType> {
        Ok(OracleType::CLOB)
    }

    fn to_sql(&self, val: &mut SqlValue) -> oracle::Result<()> {
        match self.0 {
            Some(value) => val.set(&value),
            None => val.set_null(),
        }
    }
}

/// Idempotent Oracle schema. Mirrors the PostgreSQL tables column-for-column;
/// `prompt` and `execution_spec_json` are `CLOB` because they can exceed the
/// 4000-byte `VARCHAR2` limit, and `schedule_expression` is nullable because
/// Oracle stores the one-shot empty expression as NULL.
const ORACLE_TRIGGER_SCHEMA: &[&str] = &[
    "CREATE TABLE trigger_records (
        trigger_id VARCHAR2(64) NOT NULL,
        tenant_id VARCHAR2(512) NOT NULL,
        creator_user_id VARCHAR2(512) NOT NULL,
        agent_id VARCHAR2(512),
        project_id VARCHAR2(512),
        name VARCHAR2(1024) NOT NULL,
        source VARCHAR2(64) NOT NULL,
        schedule_expression VARCHAR2(1024),
        schedule_timezone VARCHAR2(128) DEFAULT 'UTC' NOT NULL,
        schedule_kind VARCHAR2(32) DEFAULT 'cron' NOT NULL,
        prompt CLOB NOT NULL,
        state VARCHAR2(32) NOT NULL,
        next_run_at VARCHAR2(64) NOT NULL,
        last_run_at VARCHAR2(64),
        last_fired_slot VARCHAR2(64),
        last_status VARCHAR2(32),
        active_fire_slot VARCHAR2(64),
        active_run_ref VARCHAR2(64),
        created_at VARCHAR2(64) NOT NULL,
        schedule_at VARCHAR2(64),
        delivery_target VARCHAR2(1024),
        execution_spec_json CLOB,
        CONSTRAINT trigger_records_pk PRIMARY KEY (tenant_id, trigger_id)
    )",
    "CREATE INDEX trigger_records_state_next_idx
        ON trigger_records (state, next_run_at, tenant_id, trigger_id)",
    "CREATE INDEX trigger_records_tenant_created_idx
        ON trigger_records (tenant_id, created_at, trigger_id)",
    "CREATE INDEX trigger_records_scoped_list_idx
        ON trigger_records (tenant_id, creator_user_id, agent_id, project_id, created_at, trigger_id)",
    "CREATE INDEX trigger_records_active_slot_idx
        ON trigger_records (active_fire_slot, tenant_id, trigger_id)",
    "CREATE TABLE trigger_run_history (
        tenant_id VARCHAR2(512) NOT NULL,
        trigger_id VARCHAR2(64) NOT NULL,
        fire_slot VARCHAR2(64) NOT NULL,
        source VARCHAR2(64) DEFAULT 'schedule' NOT NULL,
        run_id VARCHAR2(64),
        thread_id VARCHAR2(512),
        status VARCHAR2(32) NOT NULL,
        submitted_at VARCHAR2(64) NOT NULL,
        completed_at VARCHAR2(64),
        CONSTRAINT trigger_run_history_pk PRIMARY KEY (tenant_id, trigger_id, fire_slot, source)
    )",
    "CREATE INDEX trigger_run_history_slot_idx
        ON trigger_run_history (tenant_id, trigger_id, fire_slot DESC)",
    "CREATE INDEX trigger_run_history_thread_idx
        ON trigger_run_history (tenant_id, thread_id)",
];
