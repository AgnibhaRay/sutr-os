-- =====================================================================
-- 003_autonomous_agents.sql
-- Additive schema for the Durable Autonomous Multi-Agent Runtime:
--   1. Optimistic concurrency (version) columns on mutable factory tables
--   2. agent_sessions & append-only agent_turns (externalized context + masking)
--   3. tool_executions (idempotent write receipts & governance audit)
--   4. tenant_usage_daily (per-tenant token & autonomous spend budgets)
-- =====================================================================

ALTER TABLE orders          ADD COLUMN IF NOT EXISTS version INT NOT NULL DEFAULT 1;
ALTER TABLE lots            ADD COLUMN IF NOT EXISTS version INT NOT NULL DEFAULT 1;
ALTER TABLE purchase_orders ADD COLUMN IF NOT EXISTS version INT NOT NULL DEFAULT 1;
ALTER TABLE fabric_stock    ADD COLUMN IF NOT EXISTS version INT NOT NULL DEFAULT 1;

-- One row per autonomous agent workflow session (persistent or mission-scoped).
CREATE TABLE agent_sessions (
    workflow_id       TEXT PRIMARY KEY,
    tenant_id         UUID NOT NULL REFERENCES tenants(id),
    agent_name        TEXT NOT NULL,     -- manager | ops | procurement | comms | finance
    goal              TEXT NOT NULL,
    sender_role       TEXT NOT NULL DEFAULT 'system',
    thread_id         TEXT NOT NULL DEFAULT '',
    parent_workflow_id TEXT NOT NULL DEFAULT '',
    delegation_depth  INT NOT NULL DEFAULT 0,
    taint_level       TEXT NOT NULL DEFAULT 'TRUSTED' CHECK (taint_level IN ('TRUSTED', 'UNTRUSTED_EXTERNAL')),
    status            TEXT NOT NULL DEFAULT 'RUNNING' CHECK (status IN ('RUNNING', 'WAITING_HITL', 'COMPLETED', 'FAILED', 'BLOCKED')),
    turns             INT NOT NULL DEFAULT 0,
    prompt_tokens     INT NOT NULL DEFAULT 0,
    completion_tokens INT NOT NULL DEFAULT 0,
    total_tokens      INT NOT NULL DEFAULT 0,
    writes_executed   INT NOT NULL DEFAULT 0,
    hitl_approvals    INT NOT NULL DEFAULT 0,
    rolling_summary   TEXT NOT NULL DEFAULT '',
    final_summary     TEXT NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_agent_sessions_tenant ON agent_sessions (tenant_id, updated_at DESC);
CREATE INDEX idx_agent_sessions_parent ON agent_sessions (tenant_id, parent_workflow_id);

-- APPEND-ONLY externalized turn log (keeps Temporal History tiny & enables observation masking).
CREATE TABLE agent_turns (
    id              BIGSERIAL PRIMARY KEY,
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    workflow_id     TEXT NOT NULL REFERENCES agent_sessions(workflow_id),
    turn_no         INT NOT NULL,
    role            TEXT NOT NULL CHECK (role IN ('user', 'assistant', 'tool', 'system')),
    content         TEXT NOT NULL DEFAULT '',
    tool_calls_json JSONB NOT NULL DEFAULT '[]',
    tool_call_id    TEXT NOT NULL DEFAULT '',
    tool_name       TEXT NOT NULL DEFAULT '',
    summary_stub    TEXT NOT NULL DEFAULT '',
    tokens          INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TRIGGER agent_turns_append_only BEFORE UPDATE OR DELETE ON agent_turns
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE INDEX idx_agent_turns_wf ON agent_turns (tenant_id, workflow_id, id ASC);

-- Durable idempotency & governance receipt for every autonomous tool call.
CREATE TABLE tool_executions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    workflow_id     TEXT NOT NULL,
    agent_name      TEXT NOT NULL,
    turn_no         INT NOT NULL,
    tool_call_id    TEXT NOT NULL,
    tool_name       TEXT NOT NULL,
    risk_tier       TEXT NOT NULL CHECK (risk_tier IN ('TIER_0_READ', 'TIER_1_AUTO_WRITE', 'TIER_2_HITL', 'TIER_3_PROHIBITED')),
    idempotency_key TEXT NOT NULL,
    args_hash       TEXT NOT NULL,
    args_json       JSONB NOT NULL DEFAULT '{}',
    policy_verdict  TEXT NOT NULL,  -- ALLOW | NEED_APPROVAL | DENY_REPLAN | BLOCK_FATAL
    status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'EXECUTED', 'DENIED', 'CONFLICT', 'FAILED')),
    result_json     JSONB NOT NULL DEFAULT '{}',
    escalation_id   UUID REFERENCES escalations(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ,
    UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX idx_tool_executions_tenant ON tool_executions (tenant_id, created_at DESC);
CREATE INDEX idx_tool_executions_wf     ON tool_executions (tenant_id, workflow_id, turn_no ASC);

-- Per-tenant daily token & autonomous spend cap tracker.
CREATE TABLE tenant_usage_daily (
    tenant_id        UUID NOT NULL REFERENCES tenants(id),
    day              DATE NOT NULL DEFAULT CURRENT_DATE,
    tokens_used      INT NOT NULL DEFAULT 0,
    llm_calls        INT NOT NULL DEFAULT 0,
    auto_writes      INT NOT NULL DEFAULT 0,
    auto_spend_paise BIGINT NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, day)
);

-- Enable multi-tenant Row-Level Security on all 4 new tables.
DO $$
DECLARE tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'agent_sessions', 'agent_turns', 'tool_executions', 'tenant_usage_daily'
    ] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', tbl);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (' ||
            'COALESCE(current_setting(''app.tenant_id'', true), '''') = '''' ' ||
            'OR tenant_id = current_setting(''app.tenant_id'', true)::uuid)',
            tbl
        );
    END LOOP;
END $$;
