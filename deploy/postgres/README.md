# Postgres for the executor

Postgres 16 stores the executor's action state and audit trail (the Day 5
executor plus the Tier 2 "Postgres audit/approval/action state" addition). The
executor is the only writer; the tables are created from
[`migrations/001_init.sql`](migrations/001_init.sql).

## Local Compose setup

```bash
# From the repo root. Starts Postgres 16 on host port 5433 (container 5432)
# and the executor on :18070 / metrics :9106.
docker compose -f deploy/compose.yml up -d postgres executor

# Check the stack:
docker compose -f deploy/compose.yml ps postgres executor
curl -sS http://127.0.0.1:18070/healthz
```

- Image: `postgres:16-alpine`, container `edap-postgres`.
- Host port `5433` (avoids colliding with other local stacks on 5432).
- Named volume `postgres-data` at `/var/lib/postgresql/data`.
- Dev-only credentials: database `edap`, user `edap`, password `edap`.
  Override `POSTGRES_DSN` for any shared or real deployment; never commit real
  credentials.
- Host-run executor default DSN:
  `postgres://edap:edap@localhost:5433/edap?sslmode=disable`.

The migration directory is mounted into Postgres as
`/docker-entrypoint-initdb.d` (so a fresh volume has the tables immediately)
and into the executor at `/migrations`. The executor also applies every
`*.sql` file in `EXECUTOR_MIGRATIONS_DIR` (default `deploy/postgres/migrations`)
at startup, in name order, each in a transaction under an advisory lock. Every
statement is idempotent (`CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT
EXISTS`), so both paths are safe and a restarted executor re-applies them
without error.

## Schema

| Table | Purpose |
|---|---|
| `executor_actions` | One row per `action_id`. The `action_id` PRIMARY KEY is the uniqueness guarantee: redelivery, replay or a duplicate insert can never create a second row or a second execution. Holds the effective approval flag, current state, decision/execution timestamps, the original action message (`payload JSONB`), the simulated execution result (`execution JSONB`) and the Kafka source offset. |
| `executor_audit` | Append-only audit trail (`BIGSERIAL id`): one row per state transition (`proposed`, `pending_approval`, `approved`, `rejected`, `executed`, `failed`) plus `duplicate_delivery` for redelivered messages that caused no state change. `action_id` references `executor_actions`, so a transition can never be recorded for an action that does not exist. |

State names and the `CHECK` constraint live in the migration; the authoritative
state machine and API are documented in [docs/executor.md](../../docs/executor.md).

## Inspect / verify manually

```bash
# psql inside the Compose network (no host client needed)
docker compose -f deploy/compose.yml exec postgres \
  psql -U edap -d edap -c '\dt'
docker compose -f deploy/compose.yml exec postgres \
  psql -U edap -d edap -c \
  'SELECT action_id, state, requires_approval, auto_approved, approval_source, executed_at FROM executor_actions ORDER BY created_at DESC;'
docker compose -f deploy/compose.yml exec postgres \
  psql -U edap -d edap -c \
  'SELECT id, action_id, event, actor, from_state, to_state, created_at FROM executor_audit ORDER BY id DESC LIMIT 20;'
```

Or from the host with a local `psql`:
`psql "postgres://edap:edap@localhost:5433/edap?sslmode=disable"`.

The executor never writes to Kubernetes; execution is simulated, so
`execution` contains a per-action description of what *would* have been done.

## Integration tests

`internal/executor/postgres_test.go` runs the state machine and store against a
real Postgres when `EXECUTOR_TEST_POSTGRES_DSN` is set. Those tests truncate
`executor_audit`/`executor_actions`, so they refuse to run against a database
whose name does not contain `test`. Use a dedicated database, for example:

```bash
docker compose -f deploy/compose.yml exec postgres createdb -U edap edap_executor_test
EXECUTOR_TEST_POSTGRES_DSN='postgres://edap:edap@localhost:5433/edap_executor_test?sslmode=disable' \
  go test ./internal/executor -run TestPostgres -v
```

The Compose `edap` database is kept separate from that test database so the
tests cannot wipe real action state.

## Reset

```bash
# Stop the executor and Postgres first, then drop the volume with:
docker compose -f deploy/compose.yml down -v
```

`down -v` also removes the Kafka and Redis volumes; that is the intended clean
demo slate noted in `deploy/compose.yml`. To reset only Postgres state, stop the
executor and run `TRUNCATE executor_audit, executor_actions RESTART IDENTITY;`
in the `edap` database.
