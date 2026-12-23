# kedon-agent

A long-running, crash-proof autonomous agentic engine built in **Go + Temporal + PostgreSQL**, modeled after a garment manufacturing operating system ([Kedon](https://heykedon.com/)).

Instead of wrapping an LLM around REST endpoints, `kedon-agent` separates **unstructured I/O** (reading Hinglish WhatsApp updates and challans) from **deterministic execution** (pure-Go business rules, an append-only PostgreSQL ledger, and durable Temporal workflows). Agents run orders end-to-end across **Sales, People/Karigars, Work Orders, Fabric, Finance, Dispatch, and Accounts** — interrupting the factory owner *only* when policy requires a human tap.

---

## 60-Second Live Demo (with Real Crash Recovery & 4 Live UIs)

### Option A — Zero local dependencies (Docker only — no Go, Node, Postgres, or Temporal needed)
```bash
# Clean stack (Postgres + Temporal + Go API + Worker + Next.js :3000 UI) ready for your own data:
docker compose --profile full up --build -d

# Or full animated demo with black-box Hinglish simulator:
# docker compose --profile demo up --build
```

### Option B — Local Go + Node + Docker Postgres/Temporal (with live chaos crash demo)
Prerequisites: **Go 1.24+**, **Node 22+** (optional, for the Next.js `:3000` UI), and **Docker**.

```bash
make demo
# In a second terminal (optional Next.js editorial UI):
make web
```

Then open:
- **Live Editorial UI (Next.js 15 + React Flow + SSE):** `http://127.0.0.1:3000`
- **Agent Harness Session UI (Live SSE, Turns, Tier-2 HITL, Tool Policies & Sub-Agents):** `http://127.0.0.1:8080/agents`
- **Go Embedded Live Stage (Zero-Node Constellation):** `http://127.0.0.1:8080/live`
- **Owner Fleet Console:** `http://127.0.0.1:8080/`
- **Temporal Web UI:** `http://127.0.0.1:8233`

### What happens in the demo
`make demo` seeds a Kolkata kurta factory (**Meena Garments**, 1 factory day compressed to 6s), places a 200-kurta order for **Sohan Exports**, and launches a black-box karigar/buyer simulator (`cmd/sim`) speaking Hinglish over the public inbox webhook:

1. **Autonomous Order Intake & Planning:** Sales/Order agent prices and schedules the order (`dyeing → stitching → embroidery → finishing → dispatch`). People agent assigns lots by quality and free capacity — automatically skipping **Bablu** (high rework rate) in favor of **Rafiq** and **Salma**.
2. **💥 Live Chaos Crash During Payout:** When **Maa Tara Dyeing** returns dyed fabric (with normal shrinkage inside the 3% allowance), the Finance agent transfers ₹12,008 and **kills the Go worker (`os.Exit(137)`) before PostgreSQL records `PAID`**. A replacement worker starts automatically, Temporal retries the activity with the saved `idempotency_key`, the bank replays the original UTR without moving money twice, and the ledger closes cleanly.
3. **Duplicate Dye-Lot Bill Blocked:** Moments later, Maa Tara Dyeing sends a second bill for the same dye lot (`challan 2241, ₹12,160`). PostgreSQL's `UNIQUE (tenant_id, lot_id, stage)` rejects it and logs a `DUPLICATE_BILL` leak finding.
4. **Rejects, Short Returns & Autonomous Chasing:**
   - **Salma** returns 2 rejected kurtas (`2 kharab`) → job-work for rejects is withheld and flagged.
   - **Imran** returns 4 kurtas short (`baaki baad mein`) → Work-order agent waits out the durable SLA timer, sends 2 automated WhatsApp reminders, then taps the owner to extend or `close_short`.
   - **Nasreen** sends a vague message (`92 ke aas paas`) → low confidence triggers a one-tap owner confirmation before touching the ledger.
5. **Dispatch, Invoice & P&L Close:** Dispatch agent enforces the shortfall QC gate, ships the order, waits for buyer delivery confirmation, raises the invoice, and Accounts closes the order P&L with `payments_made == bank_transfers`.

---

## Architecture

```text
  Hinglish WhatsApp / Challan             Owner Console (:8080)
              │                                    │
              ▼                                    ▼
      POST /v1/tenants/{t}/inbox          POST .../escalations/{id}/resolve
              │                                    │
              ▼                                    │ (Temporal Signal)
     ┌────────────────┐                            ▼
     │ InboxWorkflow  │── LLM extract + ──▶ ┌──────────────────────┐
     │ (deduped by ID)│   hallucination     │    OrderWorkflow     │
     └────────────────┘   guard             │  (runs factory's     │
                                            │   Policy.Stages)     │
                                            └──┬────────────────┬──┘
                             fan-out per lot   │                │ after final stage
                                               ▼                ▼
                                       ┌──────────────┐  ┌──────────────────┐
                                       │ LotWorkflow  │  │ DispatchWorkflow │
                                       │ SLA timers,  │  │ QC gate, ship,   │
                                       │ chases,      │  │ POD wait, invoice│
                                       │ reconciliation  └──────────────────┘
                                       └──────┬───────┘
                                              ▼
                                       ┌──────────────────┐
                                       │ PaymentWorkflow  │
                                       │ Reserve → Bank   │
                                       │ (idempotency key)│
                                       └────────┬─────────┘
                                                │
                         ┌──────────────────────┴──────────────────────┐
                         ▼                                             ▼
            PostgreSQL Factory Ledger                       Bank Payout Gateway
          • Append-only material_movements                 • Idempotent transfers
            (DB trigger forbids UPDATE/DELETE)               (same key = same UTR)
          • UNIQUE(tenant_id, lot_id, stage) payments
          • tenant_id + Policy JSONB on every factory
```

### Core Engineering Guarantees

| Problem | How `kedon-agent` solves it |
|---|---|
| **Durable Autonomous Multi-Agent Runtime** | `AutonomousAgentWorkflow` (`internal/workflow/agent_loop.go`) hosts 5 real LLM-driven ReAct agents (**Company Manager**, **Production Ops**, **Procurement**, **Comms Negotiator**, **Finance Controller**). Think (`ReasonOneTurn` on `kedon-llm`) and Act (`ExecuteGovernedTool` on `kedon-fleet`) are separate Temporal Activities so crashes never re-call the LLM or double-write. Externalized turns (`agent_turns`) apply Anthropic/Manus observation masking while persistent entity agents rotate via race-free `ContinueAsNew` (`AllHandlersFinished` → `ReceiveAsync` drain). |
| **4-Tier Policy Sandbox, CAS & CaMeL Taint** | Every tool call passes `internal/policy` before touching state: **Tier 0 Read**, **Tier 1 Auto-Write** (idempotent `tool_executions` + optimistic concurrency `expected_version` CAS on `reassign_lot_cas` / `split_lot_cas` / `publish_shared_context_cas`), **Tier 2 Durable HITL Pause** (`UpdateOwnerDecision`, feeding rejections back to the LLM to replan!), and **Tier 3 Prohibited**. Policy/CAS rejections return structured `DENY_REPLAN` / `CONFLICT_STALE_STATE` JSON so agents self-correct on Turn $N+1$. External WhatsApp messages carry DeepMind CaMeL `UNTRUSTED_EXTERNAL` taint labels persisted onto `shared_context` and `agent_memories` (preventing 2-hop taint laundering into trusted sessions) and hard-blocking financial/PO/order sinks even across delegations. |
| **Loop Detection, Circuit Breakers & Budgets** | Per-goal sliding-window SHA-256 `(tool, canonical_args)` loop fingerprinting stops identical repeat & `A→B→A→B` spirals without blocking subsequent goals; per-tool circuit breakers (`CLOSED`/`OPEN`/`HALF_OPEN`) protect against upstream outages; delegation depth (`<=3`) & ancestor-cycle checks enforce a strict DAG; `tenant_usage_daily` enforces both per-tenant daily token caps and `DailyAutoSpendLimitPaise` (default ₹1,00,000/day, promoting over-budget writes to Tier 2 HITL). |
| **LLM arithmetic & hallucinations** | LLMs never calculate money or mutate state directly. `internal/llm.Validate` verifies every extracted lot code, quantity, and rupee amount appears as an exact token (stripping lot/challan IDs first so `M0051` never validates `51`) — capping confidence on anything ungrounded (including invented `rejected_units`) so the owner is asked first. Inbound lot returns and delivery confirmations also verify sender phone/name against the assigned karigar or buyer (forcing owner confirmation on mismatches). Harness verifiers check every `₹` amount against live Postgres snapshots and force deterministic fallback on any blocked tool attempt. |
| **Double-paying a vendor on crash or retry** | `ReservePayment` writes `PENDING` to Postgres **before** calling the bank. A partial unique index `UNIQUE (tenant_id, lot_id, stage) WHERE status <> 'REJECTED'` blocks concurrent races and duplicate bills (and `propose_vendor_payout` is blocked on open lots so premature proposals cannot occupy the slot); `ExecuteTransfer` + `MarkPaid` run in a `NewDisconnectedContext` so mid-payout order cancellation cannot orphan `PENDING` transfers; a Postgres trigger forbids SQL tampering of settled `PAID` rows. |
| **Concurrent fabric overselling & cancellations** | `ReserveStock` acquires a ~2ms row-level `SELECT ... FOR UPDATE` lock on the single `(tenant_id, sku)` row and records an append-only `stock_movements` entry. If an order cancels or fails before production starts, a Temporal Saga compensation (`ReleaseStock` in `NewDisconnectedContext`) returns the meters — and locks the SKU row to refuse release if a `CONSUME` movement already exists (zero phantom stock). Mid-production cancellations close open `ISSUED`/`LATE` lots and mark bound agent sessions `CANCELLED`. |
| **Silent fabric leakage / register tampering** | `material_movements`, `stock_movements`, `agent_events`, `agent_messages`, `harness_runs`, `agent_turns`, and `mockbank.transfers` are strictly append-only (Postgres triggers forbid `UPDATE`, `DELETE`, and `TRUNCATE`). Split lots record append-only `TRANSFER_OUT` movements so `lot_balances` conserves issued units across parent and child lots. |
| **Dual task queues, fairness & autoscaling** | `cmd/worker` runs two isolated Temporal workers: `kedon-fleet` (deterministic workflows, ledger, priority-1 payouts) and `kedon-llm` (rate-limited LLM activities via `TaskQueueActivitiesPerSecond` + 25s heartbeats), both with SDK v1.53 **Poller Autoscaling** and per-tenant `temporal.Priority{FairnessKey, PriorityKey}` so one noisy factory never starves 499 others. Verified race-free with `go test -race`. |
| **Synchronous validated Temporal Updates** | Owner taps (`POST /escalations/{id}/resolve`) and live karigar reassignments use Temporal's synchronous validated Updates (`UpdateOwnerDecision`, `UpdateReassignLot`) so stale/duplicate taps are rejected atomically before writing workflow history (zero TOCTOU split-brain). |
| **Zero-trust security & payload encryption** | Optional client-side **AES-256-GCM `PayloadCodec`** (`KEDON_ENCRYPTION_KEY`) encrypts all Temporal payloads before they leave the worker/API + enforces a 1.5 MB Claim-Check guardrail. HTTP edge enforces 1 MiB body caps, `Content-Security-Policy` headers on consoles, scoped server-bound `KEDON_AUTH_TOKENS` (`token:tenantUUID:role`) / `KEDON_REQUIRE_AUTH`, WhatsApp `X-Hub-Signature-256` HMAC (`KEDON_WEBHOOK_SECRET`), loopback-only Docker port bindings (`127.0.0.1`), and **fail-closed RBAC** (server-bound token roles override request body `sender_role`; missing roles return 403). |
| **Company Manager Orchestrator & Shared Context Bus** | `internal/manager` + `FactorySupervisorWorkflow` act as an end-to-end Company Manager across Sales, Fabric, Purchase (`PurchaseWorkflow`), People, Work-Orders, Finance, Dispatch, and Accounts. Every agent publishes live facts to `shared_context` (blackboard) and communicates via append-only `agent_messages` + Temporal Signals (`low_stock → PurchaseWorkflow`, `duplicate_bill → vendor_risk`, live `UpdateReassignLot`, `SignalSplitLot`). Serve directives & queries via `POST /manage`. |
| **Intent-Scoped Agent Harnesses** | `internal/harness` wraps the engine in dedicated per-intent harnesses (`quote_capacity`, `leak_finance_audit`, `production_plan`, `stock_warehouse`) served via `POST /ask` — enforcing fail-closed sender-role RBAC, XML-delimited context hydration, least-privilege read-only tool allowlists (defeating indirect prompt injection), deterministic numeric verification, token usage accounting, and append-only `harness_runs` telemetry. |
| **Bounded LLM Agent Loops** | `internal/agent` runs a capped (`MaxSteps = 5`, `MaxTokens = 768`, `MaxToolsPerStep = 4`) **think → read-only tool call → propose** loop inside Temporal activities with per-step heartbeats for Exception Triage and Hinglish Comms. Tools are strictly read-only; deterministic Go validates every proposal against `Policy`. |
| **Multi-Year Entity Workflows & `ContinueAsNew`** | `FactorySupervisorWorkflow` (`supervisor:<tenant>`) runs permanently for each factory. When approaching Temporal's history limit, it drains all buffered signals via `ReceiveAsync` into `PendingSignals` and calls `NewContinueAsNewError` — compacting the log with zero dropped signals. |
| **Proactive Temporal Schedules** | `internal/schedule` registers 4 durable Temporal Schedules per factory (`Overlap=SKIP`, `Asia/Kolkata`, staggered jitter to avoid thundering herds): morning owner standup, fabric stock watchdog, weekly karigar quality review, and overdue buyer invoice chase. |
| **Long-Term Episodic Memory & Safe Deploys** | `agent_memories` stores deduplicated entity facts over months/years (tagged with CaMeL `taint_level` and fed into Triage & Comms prompts). Workflow changes are gated behind `workflow.GetVersion` and verified with `worker.NewWorkflowReplayer()` CI tests. |
| **Scaling from 1 factory to 500+** | Every table has tenant-leading composite indexes, `FORCE ROW LEVEL SECURITY`, and a dedicated non-superuser `kedon_app` (`NOBYPASSRLS`) role with fail-closed `tenant_isolation_app` policies enforced via `Store.InTenantTx` (`SET LOCAL app.tenant_id`, safe for PgBouncer transaction pooling). Each factory's stages, SLAs, shrinkage tolerances, auto-pay limits, and confidence floor live in `tenants.policy` (snapshotted into `OrderWorkflow` at start). *Note: local `docker-compose.yml` runs Temporal's dev SQLite server (see `DDQ_REPORT.md` #13) and simulated bank/WhatsApp transports; production multi-factory scale requires Temporal Server backed by Postgres/Cassandra and live RazorpayX + Meta Cloud API adapters.* |

---

## Optional: Enable Hosted LLM & Production Security Flags

By default, the inbox runs an offline Hinglish rule extractor (`internal/llm/extractor.go`) so the demo runs with zero API keys. Optional production toggles:

```bash
# Hosted OpenAI-compatible LLM (Gemini, OpenAI, Groq) with Temporal retries + rule fallback
export KEDON_LLM_API_KEY="your-key"
export KEDON_LLM_BASE_URL="https://generativelanguage.googleapis.com/v1beta/openai"
export KEDON_LLM_MODEL="gemini-2.5-flash"

# Zero-trust encryption & HTTP edge guards
export KEDON_ENCRYPTION_KEY="your-32-byte-secret"       # Client-side AES-256-GCM Temporal PayloadCodec
export KEDON_AUTH_TOKENS="tok1:11111111-1111-1111-1111-111111111111:owner"  # Server-bound tenant+role tokens
export KEDON_REQUIRE_AUTH="true"                        # Fail-closed startup guard if no auth tokens configured
export KEDON_WEBHOOK_SECRET="your-wa-hmac-secret"       # Enforces X-Hub-Signature-256 on POST /inbox
export DATABASE_URL="postgres://kedon_app:kedon_app@127.0.0.1:5433/kedon?sslmode=disable" # Non-superuser NOBYPASSRLS role
export LLM_ACTIVITIES_PER_SECOND="10"                   # Server-side rate cap on kedon-llm queue
```

---

## Project Layout & Commands

```text
cmd/
  api/          HTTP API (graceful shutdown, scoped token/HMAC guards, CSP, Temporal-first inbox) + Consoles
  worker/       Dual autoscaled Temporal workers (kedon-fleet + rate-limited kedon-llm) + schedules
  sim/          Black-box Hinglish karigar & buyer simulator
internal/
  domain/       Pure Go policy (+ AutonomyConfig + DailyAutoSpendLimitPaise), pricing, karigar ranking, reconciliation
  policy/       Deterministic 4-tier Policy Decision Point, CaMeL taint enforcer, per-goal loop detector & circuit breakers
  tools/        Governed Read+Write Tool Registry (CAS split/reassign, PO, WhatsApp, delegation) & 5 AgentSpecs
  codec/        Client-side AES-256-GCM Temporal PayloadCodec + 1.5 MB Claim-Check guard
  ledger/       Tuned pgxpool store (append-only ledgers, stock locks, CAS ops, tool_executions, agent_sessions/turns, RLS InTenantTx)
  bank/         Idempotent payout gateway boundary + Postgres-backed mock bank
  llm/          Quarantined Q-LLM Hinglish extractor, OpenAI-compatible client, token-boundary hallucination guard
  agent/        Single-turn durable TurnReasoner (OpenAI + Retry-After + Offline + Scripted) & bounded loops
  harness/      Intent-scoped read-only harnesses with fail-closed RBAC, numeric verifier + telemetry
  manager/      Company Manager Orchestrator (directives + handoff bus)
  schedule/     Idempotent Temporal Schedule bootstrapper (IST timezone + anti-thundering-herd jitter)
  activities/   Idempotent Temporal activities (agent runtime + sender-verified inbox + factory sinks + Chaos crash)
  workflow/     AutonomousAgentWorkflow (durable ReAct) + Order, Lot, Payment, Dispatch, Purchase, Inbox, Supervisor
  api/          HTTP routes (/live, /live-stream, /agents, /agents/run, /agent-stream, /manage, /inbox) + embedded Live Stage, Agent Harness UI & Fleet Console
web/            Next.js 15 + React 19 + React Flow + Tailwind v4 editorial UI (:3000, SSE proxy `/api/live-stream` + `web/Dockerfile`)
migrations/
  001_init.sql               Schema, constraints, partial payment index, composite indexes, RLS, append-only triggers
  002_seed_demo.sql          Demo factory + 7 karigars + fabric stock + initial context
  003_autonomous_agents.sql  CAS version columns, agent_sessions, append-only agent_turns, tool_executions, tenant_usage_daily
  004_ddq_hardening.sql      TRANSFER_OUT balance conservation, CaMeL taint columns, TRUNCATE/PAID immutability triggers, kedon_app NOBYPASSRLS + FORCE RLS
DDQ_REPORT.md        Independent due-diligence report (audited at 827a8f7; findings #1–#12, #14 remediated with regression tests)
VERIFICATION.md      Independent 8-part verification & performance audit protocol
LICENSE              MIT License
CLAUDE.md / AGENTS.md  Auto-discovered audit instructions for Claude Code & coding agents
```

## Independent Verification & Performance Audit

Want to stress-test this repo independently (or have Claude Code / another coding agent audit orchestration, crash safety, concurrency, security, and performance with custom data)? See **[VERIFICATION.md](./VERIFICATION.md)** (also auto-loaded via `CLAUDE.md` and `AGENTS.md`).

```bash
make up          # Start Postgres (:5433) and Temporal (:7233, UI :8233)
make test        # Unit, Temporal time-skipping workflow, and Postgres concurrency tests
make demo        # Full live end-to-end demo with chaos crash recovery
make reset       # Wipe database and re-seed fresh demo factory
make down        # Stop Docker containers
```
