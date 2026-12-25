# Sider in sutr-os

[Sider](https://github.com/AgnibhaRay/sider) v2.2 is an optional key-value and pub/sub server.
sutr-os uses it for two things only:

1. **Change hints.** After a Postgres transaction commits, the ledger store publishes a small
   "these ids changed" message for the tenant. Each API process subscribes per tenant and uses the
   hints to rebuild live views when something changed, instead of every open stream polling Postgres
   on its own timer.
2. **Rate-limit counters.** Fixed-window per-tenant request counters shared by every API process.

Postgres and Temporal remain the source of truth. Sider is off unless `SUTR_SIDER_ADDR` is set, and
with it unset every code path behaves exactly as before Sider was added.

## What Sider is not used for

None of these read from or depend on Sider, and none ever will without a new design:

- money, payments, bank transfers, ledgers, stock and stock reservations;
- idempotency keys, tool-execution receipts, approvals and escalations;
- daily token budgets, spend caps and autonomy limits;
- sessions, auth tokens, roles or tenant checks;
- Temporal workflow code (`internal/workflow`). Workflows must stay deterministic, so only
  activities, the ledger store and API handlers talk to Sider.

## Data that never goes into Sider

Snapshots never leave the process: customer and karigar names, phone numbers, message bodies,
orders, amounts, dashboards and agent turns. A change hint carries the tenant id (in the channel
name) and at most 32 agent workflow ids; above 32 ids it becomes "all sessions". The payload is
`{"s":["<workflow id>",...]}` or `{"a":true}`. Rate-limit keys hold only an integer count.

Built snapshots are shared between viewers and briefly cached **in process memory only**.

## Where it is wired

| Piece | Code | What it does |
|---|---|---|
| Config | `internal/config` | `SUTR_SIDER_ADDR`, `SUTR_SIDER_TOKEN`, `SUTR_SIDER_TLS`, `SUTR_SIDER_TIMEOUT_MS` (default 250), `SUTR_RATE_LLM_PER_MIN`, `SUTR_RATE_INBOX_PER_MIN` (0 = off) |
| Hints | `internal/changes` | `Change{Tenant, Sessions, AllSessions}`, channel names, encode/decode/merge |
| Client | `internal/sider` | fail-soft `*sider.Bus`: async publish queue, per-tenant subscriptions, `Allow`, breaker, logging |
| Publishers | `internal/ledger` | every mutating `Store` method calls `s.changed(...)` once, after the commit, never inside the transaction, and publishes nothing on error |
| Consumers | `internal/api` | per-tenant hub, shared feeds for `/live-stream`, `/agent-stream`, `/agent-sessions/{id}/stream`, read cache for `/live-snapshot` and `/dashboard`, rate-limit middleware |
| Processes | `cmd/api`, `cmd/worker` | build the bus when the address is set, set `store.Changes`, close it on shutdown |

Both the API and the worker publish, because both write to Postgres (the worker through activities).
Only the API subscribes.

## How live views use the hints

- Each API process keeps **one feed per (view, tenant)**, plus one per agent session for the session
  stream. Every SSE client of that tenant shares it. The event names and JSON (`orchestration`,
  `fleet`, `snapshot`) are unchanged, so the web app needs no change.
- A feed rebuilds when a hint for its tenant arrives (session feeds only when the hint touches their
  workflow id), with a 50 ms debounce and at most one build per 250 ms. Wakes that arrive during a
  build are merged into one more build. A frame is only sent when its hash changed.
- While the subscription is live, a 15 s safety timer rebuilds anyway, so a missed hint means at
  most a slower update, never wrong data.
- The session stream also re-queries Temporal every second regardless of hints, because workflow
  state can change without a Postgres commit.
- A slow client never blocks a feed: each viewer holds only the latest frame.

## Failure behaviour

| Situation | What happens |
|---|---|
| `SUTR_SIDER_ADDR` empty | No bus. Old handlers and polling cadence, no rate limits. |
| Address not loopback and no token | `sider.New` returns `ErrInsecure`. The process logs one error (without any token) and runs without Sider. |
| Sider not running at startup | Startup does not wait or fail. A background ping logs one warning. Views poll until the subscription becomes live. |
| Sider down, slow or killed while running | Every command has a deadline (`SUTR_SIDER_TIMEOUT_MS`). After an error a breaker skips commands for 500 ms, doubling up to 5 s. Publishes are dropped (counted), rate limits allow every request, and subscriptions report "down", so feeds poll Postgres at the old interval (live 1.2 s, session 1 s, fleet 1.5 s). No request fails because of Sider. |
| Sider back | Subscriptions report "resync": each feed rebuilds at once and the cache generation moves on, so nothing missed while down is served stale. |
| Wrong token | Same as down: commands fail, the process keeps working on Postgres. |
| Publish queue full (1024) | The hint is dropped and counted; the safety timer covers it. |

Logging follows state, not traffic: one warning when Sider becomes unreachable, one info line when
it recovers, repeats at most once per 30 s per kind, never one line per request. Tokens are never
logged.

## Keys and channels

All keys and channels contain the tenant in its canonical form (`changes.TenantKey`: trimmed, lower
case).

| Name | Kind | Lifetime |
|---|---|---|
| `sutr:changed:<tenant>` | pub/sub channel | nothing is stored; a message exists only while being delivered |
| `sutr:rl:<tenant>:<group>:<window>` | integer counter | TTL = window + slack; set with `NX` before the first `INCR`, so every key expires |

`<group>` is `llm` (`POST /ask`, `/manage`, `/agents/run`, `/agents/manager/goal`, limit
`SUTR_RATE_LLM_PER_MIN`) or `inbox` (`POST /inbox`, limit `SUTR_RATE_INBOX_PER_MIN`). `<window>` is
the index of the current one-minute window (Unix milliseconds divided by the window length).

Rate limits:

- run after `s.auth` (and, for `/inbox`, after the HMAC or Bearer check), so an unauthenticated
  caller cannot use up a tenant's quota;
- answer `429` with `Retry-After` (whole seconds, rounded up) and the body `rate limit exceeded`;
- fail open: if Sider is unreachable, slow or erroring, the request is allowed;
- are per tenant, shared by every API process. They are not per user: the API has no stable
  principal id, and the `/inbox` sender is free text;
- use a fixed window, so up to twice the limit can pass across a window boundary.

They sit on top of, and do not replace, the Temporal `LLM_ACTIVITIES_PER_SECOND` cap and the daily
token budget, which stay in Postgres and Temporal.

## The role caveat

The shared feeds and the read cache are keyed by tenant only. That is safe today because no read
handler looks at the caller's role: every role of a tenant gets the same bytes. The tenant check
(`s.auth`) always runs before anything shared is served, so a token for tenant A can never receive
tenant B's data. **If a read endpoint ever returns different data per role, its feed and cache key
must include the role.** The code has a comment saying so where the keys are built.

## The stale-write race and generation counters

The danger with a read cache invalidated by hints is this sequence: a reader starts building a
snapshot, a write commits and its hint arrives, and then the reader stores its (now stale) snapshot
in the cache after the invalidation.

sutr-os avoids it with a per-tenant generation counter:

1. The hub increments the tenant's `gen` on every change hint, and on every down and resync event.
2. A reader reads `gen` **before** its Postgres queries and stores the result under that `gen`.
3. A cached entry is served only if its `gen` equals the current `gen`, the subscription is live,
   and it is younger than 2 s.

If a write commits during the build, its hint bumps `gen`, so the entry stored afterwards is never
served. Hints are published only after the commit, so a build triggered by a hint always sees that
commit. Builds where a secondary query failed (`complete=false`) are still sent to SSE clients, as
before, but never cached.

## Why `--sync never`

The compose `sider` service runs with `--sync never` (Sider's default is `always`). Sider holds only
change hints, which are never stored, and one-minute rate counters. Nothing in it has to survive a
power loss: Postgres is the source of truth, and the worst case after a power loss is that rate
counters restart for the current minute. A Sider process crash loses nothing even with `never`,
because written data is already in the operating system's page cache.

## Token rule and deployment

- `sider.New` refuses a non-loopback address without a token (`ErrInsecure`). Loopback addresses
  (`localhost`, `127.0.0.0/8`, `::1`) may run without one, for local development.
- The compose service listens on every interface inside the container, so its entrypoint refuses
  to start without `SIDER_AUTH_TOKEN`. The token is passed as an environment variable, not as a flag
  (flags show up in process listings). api and worker receive the same value as `SUTR_SIDER_TOKEN`.
- Only the RESP port is published, on the host's loopback (`127.0.0.1:4000`). The HTTP port (4001)
  stays inside the container for the `/ready` healthcheck.
- Traffic is plain TCP unless `SUTR_SIDER_TLS=true` (system roots, server name = host). Across
  machines, use TLS or a private network.
- api and worker have no `depends_on` on `sider`: they start, and keep working, without it.

```bash
export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"    # never print it
export SUTR_SIDER_ADDR=sider:4000
docker compose --profile full --profile sider up --build -d
```

There is no published Sider image, so compose builds `sutr-sider:2.2.0` from the `v2.2.0` tag of the
Sider repository.

## Several API processes

Each API process subscribes to the tenants its clients are watching and builds each view **once
per change per process**, however many clients it serves. With two processes, a change causes two
builds. Built snapshots are intentionally **not** shared between processes through Sider: they
contain names, phone numbers and message bodies, which must not leave Postgres and process memory.

Rate counters are shared, so a tenant's limit applies across all processes.

## Left out, and why

- **Sharing built snapshots across processes.** They hold PII (see above). One build per process
  per change is cheap enough.
- **Caching Temporal query results.** Session state can change without a Postgres commit, so the
  session stream keeps querying Temporal every second.
- **Publishing from workflow code.** It would break determinism. Activities and the store cover
  every commit.
- **Durable or replayed delivery.** Hints are at most once. A missed hint costs at most one safety
  interval (15 s), and a resync rebuilds everything at once.
- **Per-user or per-sender rate limits, sliding windows, token buckets.** There is no stable
  principal id, and a fixed window is simple, cheap and easy to reason about.
- **Sider in `/healthz`.** Health stays independent of optional dependencies.
- **A published Sider image, Sider TLS in compose, an `.env.example`.** Not needed for the local
  stack; documented here instead.
- **Web app changes.** Event names and JSON are unchanged.

## Tests

```bash
export DATABASE_URL=postgres://sutr:sutr@127.0.0.1:5433/sutr?sslmode=disable
export SIDER_BIN=/path/to/sider     # a Sider 2.2 server binary; real-Sider tests skip without it
go test -race -count=1 ./internal/changes/... ./internal/sider/... ./internal/ledger/... ./internal/api/...
```

The integration tests start Sider on a free loopback port with a temporary data directory and a
random token, then kill and restart it to check the down and resync paths. See VERIFICATION.md for
the load comparison with and without Sider.

## Measured results

_To be filled in by the benchmark run: Postgres transactions and rows per second while idle, and
change-to-frame latency (p50/p95/max), for 1, 20 and 100 SSE clients on one and on two API
processes, with Sider off and on, plus behaviour while Sider is killed and restarted._
