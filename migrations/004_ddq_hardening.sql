-- =====================================================================
-- 004_ddq_hardening.sql
-- Hardening migration addressing independent due-diligence findings:
--   1. Finding #3: Append-only TRANSFER_OUT movement for split lots so
--      lot_balances conserves issued units across parent & child lots.
--   2. Finding #5: CaMeL taint_level tracking on shared_context & agent_memories
--      to eliminate 2-hop taint laundering into trusted sessions.
--   3. Finding #6: Dedicated non-superuser NOBYPASSRLS role (kedon_app) +
--      FORCE ROW LEVEL SECURITY with fail-closed tenant_isolation_app policies.
--   4. Low finding: Immutable PAID payment trigger blocking SQL tampering of
--      amount_paise / beneficiary / bank_ref once settled.
-- =====================================================================

-- 1. Support TRANSFER_OUT in append-only material_movements + conserve balance in lot_balances.
ALTER TABLE material_movements DROP CONSTRAINT IF EXISTS material_movements_direction_check;
ALTER TABLE material_movements
    ADD CONSTRAINT material_movements_direction_check
    CHECK (direction IN ('ISSUE', 'RETURN', 'REJECT', 'TRANSFER_OUT'));

CREATE OR REPLACE VIEW lot_balances AS
SELECT l.id AS lot_id, l.tenant_id,
       GREATEST(0,
           COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'ISSUE'), 0)
         - COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'TRANSFER_OUT'), 0)
       ) AS issued,
       COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'RETURN'), 0) AS returned,
       COALESCE(SUM(m.quantity) FILTER (WHERE m.direction = 'REJECT'), 0) AS rejected
FROM lots l LEFT JOIN material_movements m ON m.lot_id = l.id
GROUP BY l.id, l.tenant_id;

-- 2. Persist CaMeL provenance taint across blackboard and episodic memory.
ALTER TABLE shared_context
    ADD COLUMN IF NOT EXISTS taint_level TEXT NOT NULL DEFAULT 'TRUSTED'
    CHECK (taint_level IN ('TRUSTED', 'UNTRUSTED_EXTERNAL'));

ALTER TABLE agent_memories
    ADD COLUMN IF NOT EXISTS taint_level TEXT NOT NULL DEFAULT 'TRUSTED'
    CHECK (taint_level IN ('TRUSTED', 'UNTRUSTED_EXTERNAL'));

-- 3. Prevent tampering with settled PAID payment fields even via raw SQL UPDATE,
--    and block TRUNCATE on every append-only ledger table.
CREATE OR REPLACE FUNCTION forbid_paid_payment_tamper() RETURNS TRIGGER AS $$
BEGIN
    IF OLD.status = 'PAID' THEN
        IF NEW.amount_paise IS DISTINCT FROM OLD.amount_paise
           OR NEW.karigar_id IS DISTINCT FROM OLD.karigar_id
           OR NEW.lot_id IS DISTINCT FROM OLD.lot_id
           OR NEW.stage IS DISTINCT FROM OLD.stage
           OR NEW.bank_ref IS DISTINCT FROM OLD.bank_ref
           OR NEW.status IS DISTINCT FROM OLD.status THEN
            RAISE EXCEPTION 'settled PAID payment % is immutable', OLD.id;
        END IF;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS payments_paid_immutable ON payments;
CREATE TRIGGER payments_paid_immutable
    BEFORE UPDATE ON payments
    FOR EACH ROW EXECUTE FUNCTION forbid_paid_payment_tamper();

DO $$
DECLARE tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'material_movements','stock_movements','agent_events',
        'agent_messages','harness_runs','agent_turns'
    ] LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS %I_no_truncate ON %I', tbl, tbl);
        EXECUTE format('CREATE TRIGGER %I_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation()', tbl, tbl);
    END LOOP;
END $$;

DROP TRIGGER IF EXISTS mockbank_transfers_no_truncate ON mockbank.transfers;
CREATE TRIGGER mockbank_transfers_no_truncate
    BEFORE TRUNCATE ON mockbank.transfers
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

-- Allow CANCELLED status on agent_sessions when parent order cancels mid-flight.
ALTER TABLE agent_sessions DROP CONSTRAINT IF EXISTS agent_sessions_status_check;
ALTER TABLE agent_sessions
    ADD CONSTRAINT agent_sessions_status_check
    CHECK (status IN ('RUNNING', 'WAITING_HITL', 'COMPLETED', 'FAILED', 'BLOCKED', 'CANCELLED'));

-- 4. Dedicated non-superuser NOBYPASSRLS application role + fail-closed RLS.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'kedon_app') THEN
        CREATE ROLE kedon_app LOGIN PASSWORD 'kedon_app' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END $$;

GRANT USAGE ON SCHEMA public, mockbank TO kedon_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO kedon_app;
REVOKE TRUNCATE ON ALL TABLES IN SCHEMA public, mockbank FROM kedon_app;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA mockbank TO kedon_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public, mockbank TO kedon_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO kedon_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO kedon_app;

-- Enforce FORCE ROW LEVEL SECURITY + fail-closed tenant_isolation_app policy for kedon_app
-- (empty app.tenant_id returns 0 rows and rejects cross-tenant INSERT/UPDATE).
DO $$
DECLARE tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'orders','karigars','lots','material_movements','payments','deliveries',
        'invoices','escalations','agent_events','outbox_messages','leak_findings',
        'inbox_messages','fabric_stock','stock_movements','agent_memories',
        'harness_runs','shared_context','agent_messages','purchase_orders',
        'agent_sessions','agent_turns','tool_executions','tenant_usage_daily'
    ] LOOP
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', tbl);
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', tbl);
        -- Admin/dev owner role retains backward-compatible policy when app.tenant_id is unset.
        EXECUTE format(
            'CREATE POLICY tenant_isolation_admin ON %I TO kedon USING (' ||
            'COALESCE(current_setting(''app.tenant_id'', true), '''') = '''' ' ||
            'OR tenant_id = current_setting(''app.tenant_id'', true)::uuid)',
            tbl
        );
        -- Non-superuser application role is strictly fail-closed on BOTH read and write!
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation_app ON %I', tbl);
        EXECUTE format(
            'CREATE POLICY tenant_isolation_app ON %I TO kedon_app ' ||
            'USING (COALESCE(current_setting(''app.tenant_id'', true), '''') <> '''' ' ||
            'AND tenant_id = current_setting(''app.tenant_id'', true)::uuid) ' ||
            'WITH CHECK (COALESCE(current_setting(''app.tenant_id'', true), '''') <> '''' ' ||
            'AND tenant_id = current_setting(''app.tenant_id'', true)::uuid)',
            tbl
        );
    END LOOP;
END $$;
