-- EDAP executor schema (Postgres 16).
--
-- One row per action_id in executor_actions; the PRIMARY KEY on action_id is
-- the uniqueness guarantee that redelivery/replay can never create a second
-- action row (or a second execution). executor_audit is the append-only trail
-- of state transitions and duplicate deliveries.
--
-- This file is idempotent: the executor applies every *.sql file in this
-- directory at startup (in name order) and Compose also mounts the directory
-- into the Postgres initdb hook for a fresh volume. Keep every statement
-- re-runnable.

CREATE TABLE IF NOT EXISTS executor_actions (
    action_id TEXT PRIMARY KEY,
    incident_id TEXT NOT NULL,
    incident_type TEXT NOT NULL DEFAULT '',
    fingerprint TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL,

    -- Effective approval requirement: true when any requires_approval flag in
    -- the action message was true. auto_approved is true when the ingest policy
    -- (requires_approval=false or EXECUTOR_AUTO_APPROVE=true) approved it
    -- without a human API call; approval_source is api|policy|auto.
    requires_approval BOOLEAN NOT NULL,
    auto_approved BOOLEAN NOT NULL DEFAULT FALSE,
    approval_source TEXT NOT NULL DEFAULT '',

    decided_by TEXT NOT NULL DEFAULT '',
    decision_note TEXT NOT NULL DEFAULT '',
    reject_reason TEXT NOT NULL DEFAULT '',
    failure_reason TEXT NOT NULL DEFAULT '',

    -- Original action message as produced by the Python consumer (JSONB keeps
    -- the full diagnosis/agent metadata for the approval console and audit).
    payload JSONB NOT NULL,
    -- Simulated execution result; NULL until the action was executed.
    execution JSONB,

    -- Kafka source record, for traceability on duplicate delivery and replay.
    source_topic TEXT NOT NULL DEFAULT '',
    source_partition INTEGER NOT NULL DEFAULT 0,
    source_offset BIGINT NOT NULL DEFAULT 0,

    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    approved_at TIMESTAMPTZ,
    rejected_at TIMESTAMPTZ,
    executed_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,

    CONSTRAINT executor_actions_state_check CHECK (
        state IN ('proposed', 'pending_approval', 'approved', 'rejected', 'executed', 'failed')
    )
);

-- Newest-first listing per state (GET /actions, CountByState).
CREATE INDEX IF NOT EXISTS executor_actions_state_idx
    ON executor_actions (state, created_at DESC, action_id);

-- Correlate all actions of one incident (normally one deterministic action_id).
CREATE INDEX IF NOT EXISTS executor_actions_incident_id_idx
    ON executor_actions (incident_id);

CREATE TABLE IF NOT EXISTS executor_audit (
    id BIGSERIAL PRIMARY KEY,
    action_id TEXT NOT NULL REFERENCES executor_actions (action_id) ON DELETE CASCADE,
    incident_id TEXT NOT NULL DEFAULT '',
    -- State-transition events use the target state name; duplicate_delivery is
    -- the only non-transition event.
    event TEXT NOT NULL,
    actor TEXT NOT NULL,
    from_state TEXT NOT NULL DEFAULT '',
    to_state TEXT NOT NULL DEFAULT '',
    detail JSONB,
    created_at TIMESTAMPTZ NOT NULL
);

-- GET /audit?action_id=... (newest first) and per-action trail.
CREATE INDEX IF NOT EXISTS executor_audit_action_id_idx
    ON executor_audit (action_id, id DESC);

-- GET /audit?limit=... (global newest-first feed).
CREATE INDEX IF NOT EXISTS executor_audit_id_desc_idx
    ON executor_audit (id DESC);
