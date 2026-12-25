// Package sider is sutr-os's optional link to a Sider v2.2 server
// (github.com/AgnibhaRay/sider). It carries two things only:
//
//   - change hints (ids only) published after Postgres commits, and the
//     per-tenant subscriptions that wake live views;
//   - fixed-window rate-limit counters.
//
// Postgres and Temporal stay the source of truth. Nothing about money, stock,
// ledgers, idempotency, approvals, token budgets or autonomy limits reads from
// or depends on Sider. Every method is nil-safe and fails soft: with Sider
// unset, down, slow, or restarting, callers keep working on Postgres alone,
// startup never blocks, and logs report state changes rather than every error.
//
// Never call this package from Temporal workflow code (determinism): only
// activities, the ledger store, and API handlers may use it.
package sider

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// ErrInsecure is returned by New when the address is reachable beyond
// loopback and no token is configured.
var ErrInsecure = errors.New("sider: SUTR_SIDER_TOKEN is required when SUTR_SIDER_ADDR is not a loopback address")

// Options configures a Bus.
type Options struct {
	Addr    string        // host:port; empty disables Sider (New returns nil, nil)
	Token   string        // AUTH token; required unless Addr is loopback
	TLS     bool          // dial with TLS (system roots, ServerName = host)
	Timeout time.Duration // deadline for each command; <= 0 means 250ms
	Logger  *slog.Logger  // nil means slog.Default()
	Process string        // "api" or "worker", for log lines only
}

// Bus is a fail-soft Sider client. A nil *Bus is valid and does nothing.
type Bus struct {
	// IMPLEMENT (internal/sider agent).
}

// New validates the options and builds a Bus without connecting.
// It returns (nil, nil) when opts.Addr is empty and ErrInsecure when the
// token rule is not met. It never logs the token.
func New(opts Options) (*Bus, error) {
	if opts.Addr == "" {
		return nil, nil
	}
	return &Bus{}, nil // IMPLEMENT
}

// Enabled reports whether b is a configured bus.
func (b *Bus) Enabled() bool { return b != nil }

// Changed implements changes.Sink. It queues an asynchronous publish to
// changes.Channel(c.Tenant) and returns at once; it never blocks the caller
// and never fails the caller's write. Queued changes may be merged per tenant
// and are dropped (counted in Stats) when the queue is full or Sider is down.
func (b *Bus) Changed(ctx context.Context, c changes.Change) {} // IMPLEMENT

var _ changes.Sink = (*Bus)(nil)

// EventKind classifies a subscription event.
type EventKind int

const (
	// EventChange carries a decoded change for the subscribed tenant.
	EventChange EventKind = iota + 1
	// EventResync means the subscription is (again) live: hints may have been
	// missed, so reload everything from Postgres.
	EventResync
	// EventDown means the subscription lost its connection: poll Postgres
	// until the next EventResync.
	EventDown
)

// Event is one subscription event.
type Event struct {
	Kind   EventKind
	Change changes.Change // set for EventChange
}

// TenantSub is a subscription to one tenant's change channel. It reconnects
// on its own; Events is closed after Close or when the Bus closes.
type TenantSub struct {
	// IMPLEMENT
}

// SubscribeTenant subscribes to changes.Channel(tenant). It returns at once
// and connects in the background; the first event is EventResync once live,
// or EventDown if the first attempt fails.
func (b *Bus) SubscribeTenant(ctx context.Context, tenant string) (*TenantSub, error) {
	return nil, errors.New("sider: not implemented") // IMPLEMENT
}

// Events returns the event stream.
func (s *TenantSub) Events() <-chan Event { return nil } // IMPLEMENT

// Close ends the subscription. It is idempotent.
func (s *TenantSub) Close() {} // IMPLEMENT

// Allow counts one request against key in a fixed window and reports whether
// it is within limit. key must already include the tenant. When Sider is nil,
// unreachable, slow or erroring it fails open (allowed = true). retryAfter is
// the time left in the current window when the request is refused.
func (b *Bus) Allow(ctx context.Context, key string, limit int, window time.Duration) (allowed bool, retryAfter time.Duration) {
	return true, 0 // IMPLEMENT
}

// Ping checks connectivity and the token within the configured timeout.
func (b *Bus) Ping(ctx context.Context) error { return nil } // IMPLEMENT

// Stats are counters for tests and logs.
type Stats struct {
	Published uint64 // change messages sent
	Dropped   uint64 // changes dropped (queue full, breaker open, closed)
	Failed    uint64 // Sider commands that returned an error
}

// Stats returns a snapshot of the counters.
func (b *Bus) Stats() Stats { return Stats{} } // IMPLEMENT

// Close flushes queued changes for a short while, then closes the client and
// every subscription. It is idempotent and nil-safe.
func (b *Bus) Close() error { return nil } // IMPLEMENT
