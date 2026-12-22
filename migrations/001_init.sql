-- =====================================================================
-- Kedon Autonomous Agent Fleet — Milestone 1: Deterministic Factory Ledger
-- =====================================================================
-- Principles
--   1. Every row is scoped by tenant_id: one schema serves 1 factory or 500.
--   2. Money is BIGINT paise. Never FLOAT.
--   3. Facts are append-only (material_movements, agent_events, bank transfers):
--      the database itself refuses UPDATE/DELETE on them.
--   4. Exactly-once side effects come from UNIQUE constraints + idempotency keys,
--      not from "already_paid" booleans that race.
-- =====================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE OR REPLACE FUNCTION forbid_mutation() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL,
    owner_name  TEXT NOT NULL,
    owner_phone TEXT NOT NULL,
    policy      JSONB NOT NULL,             -- domain.Policy: the factory's autonomy blueprint
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE SEQUENCE order_code_seq START 1001;
CREATE SEQUENCE lot_code_seq START 51;

CREATE TABLE orders (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id),
    order_code       TEXT NOT NULL DEFAULT ('K' || nextval('order_code_seq')),
    buyer_name       TEXT NOT NULL,
    buyer_phone      TEXT NOT NULL DEFAULT '',
    item_name        TEXT NOT NULL,
    quantity         INT NOT NULL CHECK (quantity > 0),
    unit_price_paise BIGINT NOT NULL CHECK (unit_price_paise >= 0),
    fabric_sku       TEXT NOT NULL DEFAULT 'cambric-ivory',
    due_date         TIMESTAMPTZ NOT NULL,
    status           TEXT NOT NULL DEFAULT 'PENDING_APPROVAL' CHECK (status IN (
        'PENDING_APPROVAL', 'IN_PROGRESS', 'QC_PASSED', 'DISPATCHED', 'DELIVERED', 'REJECTED', 'CANCELLED')),
    current_stage    TEXT NOT NULL DEFAULT '',
    assessment       JSONB,
    workflow_id      TEXT NOT NULL DEFAULT '',
    idempotency_key  TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, order_code)
);
CREATE UNIQUE INDEX idx_orders_tenant_idem ON orders (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE karigars (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id),
    name             TEXT NOT NULL,
    role             TEXT NOT NULL,          -- dyer | tailor | embroiderer | finisher ...
    phone            TEXT NOT NULL,
    capacity_per_day INT NOT NULL DEFAULT 50 CHECK (capacity_per_day > 0),
    rework_count     INT NOT NULL DEFAULT 0,
    completed_lots   INT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, phone, role)
);

-- A lot is one work order handed to one karigar for one stage.
CREATE TABLE lots (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL REFERENCES tenants(id),
    order_id    UUID NOT NULL REFERENCES orders(id),
    lot_code    TEXT NOT NULL DEFAULT ('M' || lpad(nextval('lot_code_seq')::text, 4, '0')),
    stage       TEXT NOT NULL,
    seq         INT NOT NULL,
    karigar_id  UUID NOT NULL REFERENCES karigars(id),
    unit        TEXT NOT NULL CHECK (unit IN ('METERS', 'PIECES')),
    pieces_in   INT NOT NULL CHECK (pieces_in > 0),
    pieces_out  INT,
    sla_due_at  TIMESTAMPTZ NOT NULL,
    chase_count INT NOT NULL DEFAULT 0,
    status      TEXT NOT NULL DEFAULT 'ISSUED' CHECK (status IN ('ISSUED', 'LATE', 'COMPLETED', 'SHORT_CLOSED')),
    workflow_id TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, lot_code),
    UNIQUE (tenant_id, order_id, stage, seq)   -- planning is idempotent across activity retries
);

-- APPEND-ONLY: every meter or piece that leaves or returns. Balances are SUMs, never UPDATEs.
CREATE TABLE material_movements (
    id              BIGSERIAL PRIMARY KEY,
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    order_id        UUID NOT NULL REFERENCES orders(id),
    lot_id          UUID NOT NULL REFERENCES lots(id),
    karigar_id      UUID NOT NULL REFERENCES karigars(id),
    direction       TEXT NOT NULL CHECK (direction IN ('ISSUE', 'RETURN', 'REJECT')),
    unit            TEXT NOT NULL CHECK (unit IN ('METERS', 'PIECES')),
    quantity        NUMERIC(12, 2) NOT NULL CHECK (quantity > 0),
    challan_no      TEXT NOT NULL DEFAULT '',
    source          TEXT NOT NULL,            -- agent | whatsapp_text | voice | photo | owner
    confidence      NUMERIC(4, 3) NOT NULL DEFAULT 1.0,
    idempotency_key TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)       -- a webhook firing twice records once
);
CREATE TRIGGER material_movements_append_only BEFORE UPDATE OR DELETE ON material_movements
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

CREATE VIEW lot_balances AS
SELECT l.id AS lot_id, l.tenant_id,
       COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'ISSUE'), 0)  AS issued,
       COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'RETURN'), 0) AS returned,
       COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'REJECT'), 0) AS rejected
FROM lots l LEFT JOIN material_movements m ON m.lot_id = l.id
GROUP BY l.id, l.tenant_id;

-- Payments: the database makes double-paying a lot impossible.
CREATE TABLE payments (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    order_id        UUID NOT NULL REFERENCES orders(id),
    lot_id          UUID NOT NULL REFERENCES lots(id),
    karigar_id      UUID NOT NULL REFERENCES karigars(id),
    stage           TEXT NOT NULL,
    challan_no      TEXT NOT NULL DEFAULT '',
    amount_paise    BIGINT NOT NULL CHECK (amount_paise > 0),
    status          TEXT NOT NULL CHECK (status IN ('NEEDS_APPROVAL', 'PENDING', 'PAID', 'REJECTED')),
    idempotency_key TEXT NOT NULL,
    bank_ref        TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);
-- One active/settled payout per (tenant, lot, stage); rejecting an erroneous
-- unsolicited vendor bill never locks out the legitimate karigar payout.
CREATE UNIQUE INDEX idx_payments_active_lot_stage
    ON payments (tenant_id, lot_id, stage) WHERE status <> 'REJECTED';

CREATE TABLE deliveries (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         UUID NOT NULL REFERENCES tenants(id),
    order_id          UUID NOT NULL REFERENCES orders(id),
    pieces            INT NOT NULL CHECK (pieces > 0),
    carrier           TEXT NOT NULL,
    tracking_ref      TEXT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('IN_TRANSIT', 'DELIVERED')),
    received_by       TEXT,
    proof_of_delivery TEXT,
    dispatched_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at      TIMESTAMPTZ,
    UNIQUE (tenant_id, order_id)
);

CREATE TABLE invoices (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id    UUID NOT NULL REFERENCES tenants(id),
    order_id     UUID NOT NULL REFERENCES orders(id),
    invoice_no   TEXT NOT NULL,
    pieces       INT NOT NULL,
    amount_paise BIGINT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'RAISED' CHECK (status IN ('RAISED', 'PAID', 'OVERDUE')),
    due_date     TIMESTAMPTZ NOT NULL DEFAULT now() + interval '7 days',
    paid_at      TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, order_id)
);

-- The only moments a human is needed. Each one parks a workflow until the owner taps.
CREATE TABLE escalations (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL REFERENCES tenants(id),
    order_id    UUID REFERENCES orders(id),
    workflow_id TEXT NOT NULL,
    agent       TEXT NOT NULL,
    kind        TEXT NOT NULL,
    question    TEXT NOT NULL,
    options     JSONB NOT NULL DEFAULT '[]',
    context     JSONB NOT NULL DEFAULT '{}',
    status      TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'RESOLVED')),
    decision    TEXT,
    note        TEXT,
    dedupe_key  TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ,
    UNIQUE (tenant_id, dedupe_key)
);

-- APPEND-ONLY audit trail: every autonomous decision, explained.
CREATE TABLE agent_events (
    id         BIGSERIAL PRIMARY KEY,
    tenant_id  UUID NOT NULL REFERENCES tenants(id),
    order_id   UUID REFERENCES orders(id),
    agent      TEXT NOT NULL,
    kind       TEXT NOT NULL,
    message    TEXT NOT NULL,
    data       JSONB NOT NULL DEFAULT '{}',
    dedupe_key TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, dedupe_key)
);
CREATE TRIGGER agent_events_append_only BEFORE UPDATE OR DELETE ON agent_events
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- Messages the agents send (WhatsApp in production; stored here for the demo).
CREATE TABLE outbox_messages (
    id              BIGSERIAL PRIMARY KEY,
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    order_id        UUID REFERENCES orders(id),
    channel         TEXT NOT NULL DEFAULT 'whatsapp',
    recipient_name  TEXT NOT NULL,
    recipient_phone TEXT NOT NULL,
    body            TEXT NOT NULL,
    dedupe_key      TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, dedupe_key)
);

-- "It finds the money you can't see."
CREATE TABLE leak_findings (
    id           BIGSERIAL PRIMARY KEY,
    tenant_id    UUID NOT NULL REFERENCES tenants(id),
    order_id     UUID REFERENCES orders(id),
    lot_id       UUID REFERENCES lots(id),
    kind         TEXT NOT NULL,
    amount_paise BIGINT NOT NULL,
    detail       TEXT NOT NULL,
    dedupe_key   TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, dedupe_key)
);

-- Raw unstructured input (Hinglish text, voice transcripts, challan photos).
CREATE TABLE inbox_messages (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL REFERENCES tenants(id),
    external_id TEXT NOT NULL,
    sender      TEXT NOT NULL,
    body        TEXT NOT NULL,
    extraction  JSONB,
    status      TEXT NOT NULL DEFAULT 'RECEIVED',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, external_id)
);

-- ---------------------------------------------------------------------
-- Mock payout gateway (stands in for RazorpayX / bank API). Lives in its own
-- schema because in production it is *someone else's* database: the only
-- contract we rely on is "same idempotency key => same transfer".
-- ---------------------------------------------------------------------
CREATE SCHEMA mockbank;
CREATE TABLE mockbank.transfers (
    idempotency_key TEXT PRIMARY KEY,
    beneficiary     TEXT NOT NULL,
    amount_paise    BIGINT NOT NULL,
    narration       TEXT NOT NULL,
    bank_ref        TEXT NOT NULL DEFAULT ('UTR' || lpad((floor(random() * 1e10))::bigint::text, 10, '0')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TRIGGER mockbank_transfers_append_only BEFORE UPDATE OR DELETE ON mockbank.transfers
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

CREATE TABLE fabric_stock (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id            UUID NOT NULL REFERENCES tenants(id),
    sku                  TEXT NOT NULL,
    name                 TEXT NOT NULL,
    available_meters     NUMERIC(12, 2) NOT NULL CHECK (available_meters >= 0),
    reserved_meters      NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (reserved_meters >= 0),
    reorder_point_meters NUMERIC(12, 2) NOT NULL DEFAULT 200 CHECK (reorder_point_meters >= 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, sku)
);

-- APPEND-ONLY warehouse stock ledger. Concurrent OrderWorkflows serialize on the
-- single fabric_stock SKU row via SELECT ... FOR UPDATE for ~2ms, then commit.
CREATE TABLE stock_movements (
    id              BIGSERIAL PRIMARY KEY,
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    sku             TEXT NOT NULL,
    order_id        UUID REFERENCES orders(id),
    direction       TEXT NOT NULL CHECK (direction IN ('INBOUND', 'RESERVE', 'RELEASE', 'CONSUME')),
    meters          NUMERIC(12, 2) NOT NULL CHECK (meters > 0),
    idempotency_key TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);
CREATE TRIGGER stock_movements_append_only BEFORE UPDATE OR DELETE ON stock_movements
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- LONG-TERM EPISODIC MEMORY: compact facts distilled over months/years and
-- fed into bounded LLM agent loops (replaces unbounded chat transcripts).
CREATE TABLE agent_memories (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id),
    entity_type      TEXT NOT NULL CHECK (entity_type IN ('karigar', 'buyer', 'sku', 'factory')),
    entity_id        TEXT NOT NULL,
    entity_name      TEXT NOT NULL,
    fact             TEXT NOT NULL,
    fact_hash        TEXT NOT NULL,
    confidence       NUMERIC(4, 3) NOT NULL DEFAULT 0.900,
    observations     INT NOT NULL DEFAULT 1,
    last_observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, entity_type, entity_id, fact_hash)
);

CREATE INDEX idx_orders_tenant      ON orders (tenant_id, created_at DESC);
CREATE INDEX idx_stock_tenant       ON fabric_stock (tenant_id, sku);
CREATE INDEX idx_memories_entity    ON agent_memories (tenant_id, entity_type, entity_id, last_observed_at DESC);

-- APPEND-ONLY telemetry for every intent-scoped agent harness run (evals & security audit).
CREATE TABLE harness_runs (
    id            BIGSERIAL PRIMARY KEY,
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    harness_name  TEXT NOT NULL,
    intent        TEXT NOT NULL,
    sender_role   TEXT NOT NULL,
    prompt        TEXT NOT NULL,
    answer        TEXT NOT NULL,
    tools_allowed JSONB NOT NULL DEFAULT '[]',
    tools_called  JSONB NOT NULL DEFAULT '[]',
    blocked_tools JSONB NOT NULL DEFAULT '[]',
    steps             INT NOT NULL DEFAULT 0,
    latency_ms        INT NOT NULL DEFAULT 0,
    prompt_tokens     INT NOT NULL DEFAULT 0,
    completion_tokens INT NOT NULL DEFAULT 0,
    total_tokens      INT NOT NULL DEFAULT 0,
    source            TEXT NOT NULL,
    verified          BOOLEAN NOT NULL DEFAULT TRUE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TRIGGER harness_runs_append_only BEFORE UPDATE OR DELETE ON harness_runs
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE INDEX idx_harness_runs_tenant ON harness_runs (tenant_id, id DESC);

-- =====================================================================
-- SHARED CONTEXT BLACKBOARD & INTER-AGENT MESSAGE BUS
-- Every specialist agent publishes facts here so sibling agents and the
-- Company Manager share one live, consistent picture of the factory.
-- =====================================================================
CREATE TABLE shared_context (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id    UUID NOT NULL REFERENCES tenants(id),
    scope        TEXT NOT NULL,          -- company | order:K1001 | lot:M0051 | karigar:Imran | sku:cambric-ivory
    key          TEXT NOT NULL,          -- e.g. vendor_risk | low_stock | delay_alert | buyer_reliability
    author_agent TEXT NOT NULL,
    severity     TEXT NOT NULL DEFAULT 'INFO' CHECK (severity IN ('INFO', 'WARN', 'CRITICAL')),
    summary      TEXT NOT NULL,
    data         JSONB NOT NULL DEFAULT '{}',
    version      INT NOT NULL DEFAULT 1,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, scope, key)
);
CREATE INDEX idx_shared_context_tenant ON shared_context (tenant_id, updated_at DESC);
CREATE INDEX idx_shared_context_scope  ON shared_context (tenant_id, scope);

-- APPEND-ONLY inter-agent message log (agent-to-agent requests, handoffs, replies).
CREATE TABLE agent_messages (
    id           BIGSERIAL PRIMARY KEY,
    tenant_id    UUID NOT NULL REFERENCES tenants(id),
    thread_id    TEXT NOT NULL,          -- groups one multi-agent conversation/handoff
    from_agent   TEXT NOT NULL,
    to_agent     TEXT NOT NULL,          -- manager | purchase | people | work-order | fabric | finance | dispatch | sales | all
    topic        TEXT NOT NULL,          -- low_stock | duplicate_bill | lot_delayed | directive | po_received | reassign
    body         TEXT NOT NULL,
    payload      JSONB NOT NULL DEFAULT '{}',
    dedupe_key   TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, dedupe_key)
);
CREATE TRIGGER agent_messages_append_only BEFORE UPDATE OR DELETE ON agent_messages
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE INDEX idx_agent_messages_tenant ON agent_messages (tenant_id, id DESC);
CREATE INDEX idx_agent_messages_thread ON agent_messages (tenant_id, thread_id, id ASC);

-- Purchase Orders managed autonomously by the Purchase Agent (PurchaseWorkflow).
CREATE SEQUENCE po_code_seq START 101;
CREATE TABLE purchase_orders (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    po_code         TEXT NOT NULL DEFAULT ('PO-' || nextval('po_code_seq')),
    sku             TEXT NOT NULL,
    supplier_name   TEXT NOT NULL DEFAULT 'Surat Textile Mills',
    meters          NUMERIC(12, 2) NOT NULL CHECK (meters > 0),
    cost_paise      BIGINT NOT NULL CHECK (cost_paise >= 0),
    status          TEXT NOT NULL DEFAULT 'ORDERED' CHECK (status IN ('NEEDS_APPROVAL', 'ORDERED', 'RECEIVED', 'CANCELLED')),
    triggered_by    TEXT NOT NULL,       -- manager | fabric | owner
    workflow_id     TEXT NOT NULL DEFAULT '',
    idempotency_key TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    received_at     TIMESTAMPTZ,
    UNIQUE (tenant_id, po_code),
    UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX idx_po_tenant              ON purchase_orders (tenant_id, created_at DESC);
CREATE INDEX idx_orders_tenant_status   ON orders (tenant_id, status);
CREATE INDEX idx_lots_tenant_status     ON lots (tenant_id, status);
CREATE INDEX idx_lots_tenant_karigar    ON lots (tenant_id, karigar_id);
CREATE INDEX idx_movements_tenant_lot   ON material_movements (tenant_id, lot_id);
CREATE INDEX idx_payments_tenant_status ON payments (tenant_id, status);
CREATE INDEX idx_payments_tenant_upd    ON payments (tenant_id, updated_at DESC);
CREATE INDEX idx_outbox_tenant_id       ON outbox_messages (tenant_id, id DESC);
CREATE INDEX idx_findings_tenant_id     ON leak_findings (tenant_id, id DESC);
CREATE INDEX idx_findings_tenant_order  ON leak_findings (tenant_id, order_id);
CREATE INDEX idx_invoices_tenant_due    ON invoices (tenant_id, status, due_date);

-- =====================================================================
-- MULTI-TENANT ROW-LEVEL SECURITY (RLS)
-- Safe under PgBouncer transaction pooling when app connects as a
-- NOBYPASSRLS role and sets `SELECT set_config('app.tenant_id', $1, true)`
-- inside each transaction (Store.InTenantTx).
-- =====================================================================
DO $$
DECLARE tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'orders','karigars','lots','material_movements','payments','deliveries',
        'invoices','escalations','agent_events','outbox_messages','leak_findings',
        'inbox_messages','fabric_stock','stock_movements','agent_memories',
        'harness_runs','shared_context','agent_messages','purchase_orders'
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
CREATE INDEX idx_lots_order         ON lots (tenant_id, order_id);
CREATE INDEX idx_movements_lot      ON material_movements (lot_id);
CREATE INDEX idx_payments_order     ON payments (tenant_id, order_id);
CREATE INDEX idx_events_tenant      ON agent_events (tenant_id, id DESC);
CREATE INDEX idx_escalations_open   ON escalations (tenant_id) WHERE status = 'OPEN';
CREATE INDEX idx_karigars_role      ON karigars (tenant_id, role);
