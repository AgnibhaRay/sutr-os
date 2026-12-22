# AGENTS.md — Repository Guide for Coding Agents

If you are an AI coding agent asked to inspect, benchmark, or validate this repository:

1. Read **[VERIFICATION.md](./VERIFICATION.md)** for the full architecture map, honest v1 boundaries (real Postgres/Temporal/Go concurrency vs. simulated bank/WhatsApp), and the **8-part independent verification & performance audit protocol**.
2. Run every test empirically — starting with `make reset && go vet ./... && go test -race -v -count=1 ./internal/...` — then test live orchestration, mid-payout chaos crashes, concurrent stock locking, RBAC/prompt-injection guards, and HTTP/Temporal load performance using your own data.
3. Give an **unbiased engineering assessment**: report verified metrics, any bugs or race conditions found, and real bottlenecks for scaling to 500 factories. Do not parrot marketing claims from `README.md` without verifying them first.
