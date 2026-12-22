# CLAUDE.md — Independent Review & Verification Instructions

When you open or clone this repository to evaluate it, treat it as an **independent engineering audit**. Do not assume claims in `README.md` work — verify them empirically with your own test data and stress tests.

## What This Repo Is
`kedon-agent` is a **Go + Temporal + PostgreSQL** autonomous multi-agent backend modeled after a garment manufacturing OS (orders, karigar work orders, append-only fabric & stock ledgers, exactly-once payouts, autonomous fabric procurement, dispatch, episodic memory, intent-scoped harnesses, and an end-to-end Company Manager orchestrator).

## Required Reading Before Testing
Read **[VERIFICATION.md](./VERIFICATION.md)** in full. It contains:
- The exact codebase map and honest scope (what is real vs. mocked in v1)
- Clean boot instructions (`make reset`, `make build`)
- An **8-part independent audit & performance test protocol** covering:
  1. `go vet ./...` and `go test -race -v -count=1 ./internal/...`
  2. Postgres append-only triggers & uniqueness constraints
  3. Live mid-payout worker crash (`KEDON_CHAOS_CRASH_AFTER_TRANSFER=true`) & duplicate bill blocking
  4. Concurrent fabric stock oversell stress test & cancellation Saga (`ReleaseStock`)
  5. Live Autonomous Agent Runtime (`POST /agents/run`, `AutonomousAgentWorkflow`, self-correction on `DENY_REPLAN`, CAS `SplitLotCAS`/`ReassignLotCAS`, `delegate_to_agent`, `agent_sessions` & `tool_executions`) plus Company Manager (`POST /manage`), `PurchaseWorkflow`, synchronous Temporal Updates (`UpdateOwnerDecision`, `UpdateReassignLot`), `shared_context`, and `agent_messages`
  6. Multi-year `FactorySupervisorWorkflow` & persistent `AutonomousAgentWorkflow` (`ContinueAsNew` + `AllHandlersFinished` + `ReceiveAsync` drain), jittered Temporal Schedules, dual queues (`kedon-fleet` + `kedon-llm`), and `workflow.GetVersion` / `WorkflowReplayer` replay safety
  7. Fail-closed RBAC (empty role / `karigar` / `manager` / `owner`), DeepMind CaMeL `UNTRUSTED_EXTERNAL` taint blocking on financial/PO sinks, HMAC/Bearer guards, `AES-256-GCM` payload codec, loop-breaker/circuit-breaker, and indirect prompt-injection / hallucination guards
  8. Load & latency benchmarks (`/dashboard` parallel `errgroup` p50/p95, concurrent `/inbox` webhook bursts, multi-worker failover)

## Rules for Your Audit
- **Generate your own realistic test inputs** (new orders, custom Hinglish/English messages, concurrent bursts, adversarial prompts) instead of only running `make demo`.
- **Report both passes and real weaknesses/bugs** objectively, with exact metrics and reproduction steps.
- **Do not modify application code** unless the user explicitly asks you to fix something you discovered.
