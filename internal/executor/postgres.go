package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

// migrationLockID is a Postgres advisory-lock key ("edap") that serializes
// migration runs when several executor replicas start at the same time.
const migrationLockID int64 = 0x65646170

// actionColumns is the select list shared by every action read; it must match
// the argument order of scanAction and the INSERT/UPDATE statements.
const actionColumns = `action_id, incident_id, incident_type, fingerprint, state,
	requires_approval, auto_approved, approval_source, decided_by, decision_note,
	reject_reason, failure_reason, payload, execution,
	source_topic, source_partition, source_offset,
	created_at, updated_at, approved_at, rejected_at, executed_at, failed_at`

// PostgresStore is the durable production Store. Each operation uses the
// unique PRIMARY KEY on executor_actions.action_id; rows read inside a
// transaction are locked with SELECT ... FOR UPDATE so concurrent decisions on
// the same action serialize.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore connects to Postgres and applies the SQL migrations in
// migrationsDir (every *.sql file, in name order). The migrations are
// idempotent, so applying them on every startup is safe and also upgrades a
// volume that was initialised before a migration was added.
//
// The error returned on a malformed DSN is deliberately generic: DSNs can
// contain credentials and must not leak into logs.
func NewPostgresStore(ctx context.Context, dsn, migrationsDir string) (*PostgresStore, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("parse POSTGRES_DSN: invalid PostgreSQL connection string")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	store := &PostgresStore{pool: pool}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if migrationsDir != "" {
		if err := store.Migrate(ctx, migrationsDir); err != nil {
			pool.Close()
			return nil, err
		}
	}
	return store, nil
}

// Migrate applies every *.sql file in dir in name order, each in its own
// transaction under an advisory lock. Files must be re-runnable; the executor
// applies them on every startup.
func (s *PostgresStore) Migrate(ctx context.Context, dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read migrations directory %q: %w", dir, err)
	}
	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		files = append(files, entry.Name())
	}
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("no *.sql migrations found in %q", dir)
	}

	for _, name := range files {
		sqlBytes, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if err := s.applyMigration(ctx, name, string(sqlBytes)); err != nil {
			return err
		}
	}
	return nil
}

func (s *PostgresStore) applyMigration(ctx context.Context, name, sqlText string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", name, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLockID); err != nil {
		return fmt.Errorf("acquire migration lock for %s: %w", name, err)
	}
	// pgx runs argument-less Exec with the simple protocol, which allows the
	// multi-statement migration file.
	if _, err := tx.Exec(ctx, sqlText); err != nil {
		return fmt.Errorf("apply migration %s: %w", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migration %s: %w", name, err)
	}
	return nil
}

// Ping implements Store.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close implements Store.
func (s *PostgresStore) Close() error {
	s.pool.Close()
	return nil
}

// WithTx implements Store using a Postgres transaction. Any error from fn (or
// from COMMIT) rolls the transaction back.
func (s *PostgresStore) WithTx(ctx context.Context, fn func(tx Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := fn(&postgresTx{tx: tx}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// GetAction implements Store.
func (s *PostgresStore) GetAction(ctx context.Context, actionID string) (ActionRecord, error) {
	rec, err := scanAction(s.pool.QueryRow(ctx,
		`SELECT `+actionColumns+` FROM executor_actions WHERE action_id = $1`, actionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return ActionRecord{}, ErrNotFound
	}
	if err != nil {
		return ActionRecord{}, fmt.Errorf("get action %s: %w", actionID, err)
	}
	return rec, nil
}

// ListActions implements Store: newest-first by created_at, action_id ascending
// as the tie-breaker. Limit <= 0 means no limit (LIMIT NULL).
func (s *PostgresStore) ListActions(ctx context.Context, filter ListFilter) ([]ActionRecord, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+actionColumns+` FROM executor_actions
		 WHERE ($1::text = '' OR state = $1)
		 ORDER BY created_at DESC, action_id ASC
		 LIMIT NULLIF($2::bigint, 0)`,
		filter.State, int64(filter.Limit))
	if err != nil {
		return nil, fmt.Errorf("list actions: %w", err)
	}
	return scanActions(rows)
}

// ListAudit implements Store: newest-first by ID (append order). Limit <= 0
// means no limit.
func (s *PostgresStore) ListAudit(ctx context.Context, filter audit.Filter) ([]audit.Event, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, action_id, incident_id, event, actor, from_state, to_state, detail, created_at
		 FROM executor_audit
		 WHERE ($1::text = '' OR action_id = $1) AND ($2::text = '' OR event = $2)
		 ORDER BY id DESC
		 LIMIT NULLIF($3::bigint, 0)`,
		filter.ActionID, filter.Event, int64(filter.Limit))
	if err != nil {
		return nil, fmt.Errorf("list audit: %w", err)
	}
	defer rows.Close()

	events := make([]audit.Event, 0)
	for rows.Next() {
		var (
			ev     audit.Event
			detail []byte
		)
		if err := rows.Scan(&ev.ID, &ev.ActionID, &ev.IncidentID, &ev.Event, &ev.Actor,
			&ev.FromState, &ev.ToState, &detail, &ev.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan audit event: %w", err)
		}
		if len(detail) > 0 {
			if err := json.Unmarshal(detail, &ev.Detail); err != nil {
				return nil, fmt.Errorf("decode audit detail for event %d: %w", ev.ID, err)
			}
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate audit events: %w", err)
	}
	return events, nil
}

// CountByState implements Store.
func (s *PostgresStore) CountByState(ctx context.Context) (map[State]int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT state, COUNT(*) FROM executor_actions GROUP BY state`)
	if err != nil {
		return nil, fmt.Errorf("count actions by state: %w", err)
	}
	defer rows.Close()

	counts := make(map[State]int64, len(States))
	for rows.Next() {
		var (
			state string
			count int64
		)
		if err := rows.Scan(&state, &count); err != nil {
			return nil, fmt.Errorf("scan action state count: %w", err)
		}
		counts[State(state)] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate action state counts: %w", err)
	}
	return counts, nil
}

// postgresTx is the Tx view over a Postgres transaction.
type postgresTx struct {
	tx pgx.Tx
}

// GetAction locks the row with SELECT ... FOR UPDATE so concurrent decisions
// on the same action_id are serialized until the transaction ends.
func (t *postgresTx) GetAction(ctx context.Context, actionID string) (ActionRecord, error) {
	rec, err := scanAction(t.tx.QueryRow(ctx,
		`SELECT `+actionColumns+` FROM executor_actions WHERE action_id = $1 FOR UPDATE`, actionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return ActionRecord{}, ErrNotFound
	}
	if err != nil {
		return ActionRecord{}, fmt.Errorf("get action %s for update: %w", actionID, err)
	}
	return rec, nil
}

// InsertAction relies on the action_id PRIMARY KEY: ON CONFLICT DO NOTHING
// makes a duplicate insert a no-op and reports created=false.
func (t *postgresTx) InsertAction(ctx context.Context, rec ActionRecord) (bool, error) {
	if len(rec.Message) == 0 {
		return false, fmt.Errorf("action %s has an empty message payload", rec.ActionID)
	}
	execution, err := marshalExecution(rec.Execution)
	if err != nil {
		return false, err
	}
	tag, err := t.tx.Exec(ctx,
		`INSERT INTO executor_actions (
			action_id, incident_id, incident_type, fingerprint, state,
			requires_approval, auto_approved, approval_source, decided_by, decision_note,
			reject_reason, failure_reason, payload, execution,
			source_topic, source_partition, source_offset,
			created_at, updated_at, approved_at, rejected_at, executed_at, failed_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)
		ON CONFLICT (action_id) DO NOTHING`,
		rec.ActionID, rec.IncidentID, rec.IncidentType, rec.Fingerprint, rec.State,
		rec.RequiresApproval, rec.AutoApproved, rec.ApprovalSource, rec.DecidedBy, rec.DecisionNote,
		rec.RejectReason, rec.FailureReason, []byte(rec.Message), execution,
		rec.Source.Topic, rec.Source.Partition, rec.Source.Offset,
		rec.CreatedAt, rec.UpdatedAt, rec.ApprovedAt, rec.RejectedAt, rec.ExecutedAt, rec.FailedAt,
	)
	if err != nil {
		return false, fmt.Errorf("insert action %s: %w", rec.ActionID, err)
	}
	return tag.RowsAffected() == 1, nil
}

// UpdateAction persists the mutable fields of an existing row.
func (t *postgresTx) UpdateAction(ctx context.Context, rec ActionRecord) error {
	execution, err := marshalExecution(rec.Execution)
	if err != nil {
		return err
	}
	tag, err := t.tx.Exec(ctx,
		`UPDATE executor_actions SET
			state = $2, auto_approved = $3, approval_source = $4, decided_by = $5, decision_note = $6,
			reject_reason = $7, failure_reason = $8, execution = $9,
			updated_at = $10, approved_at = $11, rejected_at = $12, executed_at = $13, failed_at = $14
		 WHERE action_id = $1`,
		rec.ActionID, rec.State, rec.AutoApproved, rec.ApprovalSource, rec.DecidedBy, rec.DecisionNote,
		rec.RejectReason, rec.FailureReason, execution,
		rec.UpdatedAt, rec.ApprovedAt, rec.RejectedAt, rec.ExecutedAt, rec.FailedAt,
	)
	if err != nil {
		return fmt.Errorf("update action %s: %w", rec.ActionID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("update action %s: %w", rec.ActionID, ErrNotFound)
	}
	return nil
}

// AppendAudit inserts the audit events in order. IDs are assigned by the
// BIGSERIAL sequence, so ordering is preserved.
func (t *postgresTx) AppendAudit(ctx context.Context, events ...audit.Event) error {
	for _, ev := range events {
		var detail []byte
		if ev.Detail != nil {
			encoded, err := json.Marshal(ev.Detail)
			if err != nil {
				return fmt.Errorf("marshal audit detail for action %s: %w", ev.ActionID, err)
			}
			detail = encoded
		}
		if _, err := t.tx.Exec(ctx,
			`INSERT INTO executor_audit (action_id, incident_id, event, actor, from_state, to_state, detail, created_at)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			ev.ActionID, ev.IncidentID, ev.Event, ev.Actor, ev.FromState, ev.ToState, detail, ev.CreatedAt,
		); err != nil {
			return fmt.Errorf("insert audit %s for action %s: %w", ev.Event, ev.ActionID, err)
		}
	}
	return nil
}

// scanAction scans one row selected with actionColumns and re-derives the
// proposed-actions list from the stored action message. ApprovedAt/RejectedAt/
// ExecutedAt/FailedAt are scanned as **time.Time, which pgx maps to NULL or an
// allocated time.
func scanAction(row pgx.Row) (ActionRecord, error) {
	var (
		rec        ActionRecord
		state      string
		payload    []byte
		execution  []byte
		approvedAt *time.Time
		rejectedAt *time.Time
		executedAt *time.Time
		failedAt   *time.Time
	)
	err := row.Scan(
		&rec.ActionID, &rec.IncidentID, &rec.IncidentType, &rec.Fingerprint, &state,
		&rec.RequiresApproval, &rec.AutoApproved, &rec.ApprovalSource, &rec.DecidedBy, &rec.DecisionNote,
		&rec.RejectReason, &rec.FailureReason, &payload, &execution,
		&rec.Source.Topic, &rec.Source.Partition, &rec.Source.Offset,
		&rec.CreatedAt, &rec.UpdatedAt, &approvedAt, &rejectedAt, &executedAt, &failedAt,
	)
	if err != nil {
		return ActionRecord{}, err
	}

	rec.State = state
	rec.Message = json.RawMessage(payload)
	rec.ApprovedAt = approvedAt
	rec.RejectedAt = rejectedAt
	rec.ExecutedAt = executedAt
	rec.FailedAt = failedAt

	if len(execution) > 0 {
		var result ExecutionResult
		if err := json.Unmarshal(execution, &result); err != nil {
			return ActionRecord{}, fmt.Errorf("decode execution for action %s: %w", rec.ActionID, err)
		}
		rec.Execution = &result
		// execution_mode and verification are promoted from the execution JSONB
		// (no schema migration needed); the API exposes them at the top level.
		rec.ExecutionMode = result.ExecutionMode
		rec.Verification = result.Verification
	}

	var msg ActionMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return ActionRecord{}, fmt.Errorf("decode action message for action %s: %w", rec.ActionID, err)
	}
	rec.ProposedActions = msg.ProposedActions()
	return rec, nil
}

func scanActions(rows pgx.Rows) ([]ActionRecord, error) {
	defer rows.Close()
	out := make([]ActionRecord, 0)
	for rows.Next() {
		rec, err := scanAction(rows)
		if err != nil {
			return nil, fmt.Errorf("scan action: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate actions: %w", err)
	}
	return out, nil
}

// marshalExecution returns nil (SQL NULL) for a nil result and JSON otherwise.
func marshalExecution(exec *ExecutionResult) ([]byte, error) {
	if exec == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(exec)
	if err != nil {
		return nil, fmt.Errorf("marshal execution result: %w", err)
	}
	return encoded, nil
}
