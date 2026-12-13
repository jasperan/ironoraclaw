#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────
# IronOraClaw — Oracle AI Database setup script
#
# This script:
#   1. Starts the Oracle AI Database Free container (or checks it is running)
#   2. Waits for the database to become healthy
#   3. Creates an ASSM tablespace (required for VECTOR columns, ORA-43853)
#   4. Creates the ironoraclaw application user with the required grants
#
# The schema itself (filesystem, events, sequences, triggers, vector index)
# is created idempotently by IronOraClaw at startup, so there is no separate
# migration step: start the runtime with DATABASE_BACKEND=oracle.
#
# Usage:
#   ORACLE_PWD=<sys password> ./scripts/setup-oracle.sh
#   ORACLE_PWD=<sys> IRONORACLAW_ORACLE_PASSWORD=<app> ./scripts/setup-oracle.sh
# ──────────────────────────────────────────────────────────────
set -euo pipefail

if [ -z "${ORACLE_PWD:-}" ]; then
    echo "error: ORACLE_PWD (the SYS/SYSTEM password of the container) must be set" >&2
    exit 1
fi
APP_PWD="${IRONORACLAW_ORACLE_PASSWORD:-$ORACLE_PWD}"
ORACLE_CONTAINER="${ORACLE_CONTAINER:-ironoraclaw-oracle}"
ORACLE_PORT="${ORACLE_PORT:-1521}"
ORACLE_SERVICE="${ORACLE_SERVICE:-FREEPDB1}"
ORACLE_USER="${IRONORACLAW_ORACLE_USER:-ironoraclaw}"
ORACLE_TABLESPACE="${ORACLE_TABLESPACE:-IRONORACLAW_TS}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-600}"

info()  { echo "==> $*"; }
error() { echo "error: $*" >&2; }

# ── 1. Ensure the Oracle container is running ─────────────────

CONTAINER_CLI="${CONTAINER_CLI:-docker}"
if ! command -v "$CONTAINER_CLI" >/dev/null 2>&1; then
    if command -v podman >/dev/null 2>&1; then
        CONTAINER_CLI="podman"
    else
        error "Neither docker nor podman found. Install one and try again."
        exit 1
    fi
fi

container_running() {
    "$CONTAINER_CLI" inspect -f '{{.State.Running}}' "$ORACLE_CONTAINER" 2>/dev/null | grep -q true
}

container_exists() {
    "$CONTAINER_CLI" inspect "$ORACLE_CONTAINER" >/dev/null 2>&1
}

if container_running; then
    info "Oracle container '$ORACLE_CONTAINER' is already running."
elif container_exists; then
    info "Starting existing Oracle container '$ORACLE_CONTAINER'..."
    "$CONTAINER_CLI" start "$ORACLE_CONTAINER"
else
    info "Starting Oracle AI Database Free via docker compose..."
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
    ORACLE_PWD="$ORACLE_PWD" "$CONTAINER_CLI" compose -f "$PROJECT_DIR/docker-compose.yml" up oracle-db -d
fi

# ── 2. Wait for the database to become healthy ───────────────

info "Waiting for Oracle AI Database to become healthy (up to ${MAX_WAIT_SECONDS}s)..."

run_sql() {
    "$CONTAINER_CLI" exec -i "$ORACLE_CONTAINER" \
        sqlplus -s "system/${ORACLE_PWD}@localhost:1521/${ORACLE_SERVICE}"
}

elapsed=0
interval=10
while [ "$elapsed" -lt "$MAX_WAIT_SECONDS" ]; do
    health=$("$CONTAINER_CLI" inspect -f '{{.State.Health.Status}}' "$ORACLE_CONTAINER" 2>/dev/null || echo "unknown")
    if [ "$health" = "healthy" ]; then
        info "Oracle AI Database is healthy."
        break
    fi
    if echo 'SELECT 1 FROM DUAL;' | run_sql >/dev/null 2>&1; then
        info "Oracle AI Database is responding to queries."
        break
    fi
    printf "  ... still waiting (%ds elapsed, health=%s)\n" "$elapsed" "$health"
    sleep "$interval"
    elapsed=$((elapsed + interval))
done

if [ "$elapsed" -ge "$MAX_WAIT_SECONDS" ]; then
    error "Oracle AI Database did not become healthy within ${MAX_WAIT_SECONDS} seconds."
    error "Check container logs: $CONTAINER_CLI logs $ORACLE_CONTAINER"
    exit 1
fi

# ── 3+4. Tablespace and application user ──────────────────────

info "Creating tablespace '${ORACLE_TABLESPACE}' and user '${ORACLE_USER}'..."

run_sql <<EOSQL
WHENEVER SQLERROR EXIT FAILURE
SET SERVEROUTPUT ON
DECLARE
  ts_exists EXCEPTION;
  PRAGMA EXCEPTION_INIT(ts_exists, -1543);
  dir VARCHAR2(512);
BEGIN
  -- The Free image has no OMF destination, so place the datafile next to
  -- the PDB's SYSTEM datafile.
  SELECT SUBSTR(file_name, 1, INSTR(file_name, '/', -1)) INTO dir
    FROM dba_data_files WHERE tablespace_name = 'SYSTEM' AND ROWNUM = 1;
  EXECUTE IMMEDIATE 'CREATE TABLESPACE ${ORACLE_TABLESPACE} DATAFILE '''
    || dir || LOWER('${ORACLE_TABLESPACE}') || '01.dbf'' SIZE 64M AUTOEXTEND ON NEXT 64M MAXSIZE 4G SEGMENT SPACE MANAGEMENT AUTO';
EXCEPTION
  WHEN ts_exists THEN NULL;
END;
/
DECLARE
  user_exists EXCEPTION;
  PRAGMA EXCEPTION_INIT(user_exists, -1920);
BEGIN
  EXECUTE IMMEDIATE 'CREATE USER ${ORACLE_USER} IDENTIFIED BY "${APP_PWD}" DEFAULT TABLESPACE ${ORACLE_TABLESPACE} QUOTA UNLIMITED ON ${ORACLE_TABLESPACE}';
EXCEPTION
  WHEN user_exists THEN
    EXECUTE IMMEDIATE 'ALTER USER ${ORACLE_USER} IDENTIFIED BY "${APP_PWD}" DEFAULT TABLESPACE ${ORACLE_TABLESPACE} QUOTA UNLIMITED ON ${ORACLE_TABLESPACE}';
END;
/
GRANT CONNECT, RESOURCE, CREATE SESSION TO ${ORACLE_USER};
GRANT CREATE TABLE, CREATE SEQUENCE, CREATE TRIGGER, CREATE PROCEDURE TO ${ORACLE_USER};
GRANT DB_DEVELOPER_ROLE TO ${ORACLE_USER};
EXIT;
EOSQL

info "Oracle AI Database setup complete."
echo ""
echo "  Start IronOraClaw against it:"
echo "    export DATABASE_BACKEND=oracle"
echo "    export IRONORACLAW_ORACLE_HOST=localhost IRONORACLAW_ORACLE_PORT=${ORACLE_PORT}"
echo "    export IRONORACLAW_ORACLE_SERVICE=${ORACLE_SERVICE} IRONORACLAW_ORACLE_USER=${ORACLE_USER}"
echo "    export IRONORACLAW_ORACLE_PASSWORD=<app password>"
echo "    ironoraclaw serve        # schema is created on first start"
