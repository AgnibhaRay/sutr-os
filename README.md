# kedon-agent

A long-running, crash-proof autonomous agentic engine built in **Go + Temporal + PostgreSQL**, modeled after a garment manufacturing operating system ([Kedon](https://heykedon.com/)).

Instead of wrapping an LLM around REST endpoints, `kedon-agent` separates **unstructured I/O** (reading Hinglish WhatsApp updates and challans) from **deterministic execution** (pure-Go business rules, an append-only PostgreSQL ledger, and durable Temporal workflows). Agents run orders end-to-end across **Sales, People/Karigars, Work Orders, Fabric, Finance, Dispatch, and Accounts** — interrupting the factory owner *only* when policy requires a human tap.

---

## 60-Second Live Demo (with Real Crash Recovery)

### Option A — Zero local dependencies (Docker only — no Go, Postgres, or Temporal needed)
```bash
docker compose --profile demo up --build
# Or clean stack without simulator (to send your own data):
# docker compose --profile full up --build
```

### Option B — Local Go + Docker Postgres/Temporal (with live chaos crash demo)
Prerequisites: **Go 1.24+** and **Docker**.

```bash
make demo
```

Then open:
- **Owner Fleet Console:** `http://localhost:8080`
- **Temporal Web UI:** `http://localhost:8233`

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
| **LLM arithmetic & hallucinations** | LLMs never calculate money or mutate state. `internal/llm.Validate` verifies every extracted lot code, quantity, and rupee amount literally appears in the source text — capping confidence on anything ungrounded so the owner is asked first. |
| **Double-paying a vendor on crash or retry** | `ReservePayment` writes `PENDING` to Postgres **before** calling the bank. `UNIQUE (tenant_id, lot_id, stage)` blocks concurrent races and second bills; the saved `idempotency_key` goes to the bank so crash retries replay the original receipt. |
| **Concurrent fabric overselling & cancellations** | `ReserveStock` acquires a ~2ms row-level `SELECT ... FOR UPDATE` lock on the single `(tenant_id, sku)` row (never a global lock or in-memory mutex) and records an append-only `stock_movements` entry. If an order cancels or fails before production starts, a Temporal Saga compensation (`ReleaseStock` in `NewDisconnectedContext`) returns the exact meters to warehouse stock. |
| **Silent fabric leakage / register tampering** | `material_movements` and `stock_movements` are strictly append-only (enforced by the `forbid_mutation()` Postgres trigger). Balances are `SUM`s over `lot_balances`, never mutable `UPDATE`s. |
| **Production Go concurrency & horizontal scale** | Stateless Go workers run CPU-scaled Temporal activity/workflow/poller pools with graceful drain (`WorkerStopTimeout`), pooled HTTP/TLS transports for LLM calls, tuned `pgxpool` sizing, and `errgroup` parallel fan-out across 9 concurrent Postgres queries on dashboard refreshes. Verified race-free with `go test -race`. |
| **Company Manager Orchestrator & Shared Context Bus** | `internal/manager` + `FactorySupervisorWorkflow` act as an end-to-end Company Manager across Sales, Fabric, Purchase (`PurchaseWorkflow`), People, Work-Orders, Finance, Dispatch, and Accounts. Every agent publishes live facts to `shared_context` (blackboard) and communicates via append-only `agent_messages` + Temporal Signals (`low_stock → PurchaseWorkflow`, `duplicate_bill → vendor_risk`, live `SignalReassignLot`). Serve directives & queries via `POST /manage`. |
| **Intent-Scoped Agent Harnesses** | `internal/harness` wraps the engine in dedicated per-intent harnesses (`quote_capacity`, `leak_finance_audit`, `production_plan`, `stock_warehouse`) served via `POST /ask` — enforcing Layer 0 sender-role RBAC, scoped context hydration, least-privilege read-only tool allowlists (defeating indirect prompt injection), deterministic verification, and append-only `harness_runs` telemetry. |
| **Bounded LLM Agent Loops** | `internal/agent` runs a capped (`MaxSteps = 5`) **think → read-only tool call → propose** loop inside Temporal activities for Exception Triage and Hinglish Comms. Tools are strictly read-only (`get_karigar_candidates`, `recall_memories`, `get_fabric_stock`, `get_factory_snapshot`); deterministic Go validates every proposal against `Policy`. |
| **Multi-Year Entity Workflows & `ContinueAsNew`** | `FactorySupervisorWorkflow` (`supervisor:<tenant>`) runs permanently for each factory. When approaching Temporal's history limit, it drains all buffered signals via `ReceiveAsync` into `PendingSignals` and calls `NewContinueAsNewError` — compacting the log with zero dropped signals. |
| **Proactive Temporal Schedules** | `internal/schedule` registers 4 durable Temporal Schedules per factory (`Overlap=SKIP`): morning owner standup, fabric stock watchdog, weekly karigar quality review, and overdue buyer invoice chase. |
| **Long-Term Episodic Memory & Safe Deploys** | `agent_memories` stores deduplicated entity facts over months/years (fed into Triage & Comms prompts). New workflow branches in `LotWorkflow` are gated behind `workflow.GetVersion` so deploying new agent capabilities never breaks in-flight orders during replay. |
| **Scaling from 1 factory to 500+** | Every table and query is scoped by `tenant_id`, and `TEMPORAL_TASK_QUEUE` supports tenant-sharded worker queues. Each factory's stages, SLAs, shrinkage tolerances, auto-pay limits, and confidence floor live in `tenants.policy` (snapshotted into `OrderWorkflow` at start so mid-flight orders never break when rules change). |

---

## Optional: Enable a Hosted LLM

By default, the inbox runs an offline Hinglish rule extractor (`internal/llm/extractor.go`) so the demo runs with zero API keys. To plug in Gemini, OpenAI, or Groq (with automatic fallback to rules + hallucination guard):

```bash
export KEDON_LLM_API_KEY="your-key"
export KEDON_LLM_BASE_URL="https://generativelanguage.googleapis.com/v1beta/openai"
export KEDON_LLM_MODEL="gemini-2.5-flash"
```

---

## Project Layout & Commands

```text
cmd/
  api/          HTTP API (graceful shutdown) + embedded Company Manager Console
  worker/       CPU-scaled Temporal worker hosting all 7 agent workflows + schedules
  sim/          Black-box Hinglish karigar & buyer simulator
internal/
  domain/       Pure Go policy, pricing, karigar ranking, reconciliation (zero I/O)
  ledger/       Tuned pgxpool store (append-only ledgers, stock locks, memory, blackboard, bus, POs)
  bank/         Idempotent payout gateway boundary + Postgres-backed mock bank
  llm/          Hinglish extractor, OpenAI-compatible client, hallucination guard
  agent/        Bounded tool-calling LLM loops (Exception Triage & Comms agents)
  harness/      Intent-scoped read-only harnesses with RBAC + telemetry
  manager/      End-to-end Company Manager Orchestrator (directives + handoff bus)
  schedule/     Idempotent Temporal Schedule bootstrapper
  activities/   Idempotent Temporal activities + Chaos crash injector
  workflow/     Order, Lot, Payment, Dispatch, Purchase, Inbox, and FactorySupervisor workflows
  api/          HTTP routes + live dark-mode Mission-Control Console
migrations/
  001_init.sql       Schema, constraints, views, append-only triggers
  002_seed_demo.sql  Demo factory + 7 karigars + fabric stock + initial context
VERIFICATION.md      Independent 8-part verification & performance audit protocol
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
