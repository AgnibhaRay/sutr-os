package api

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
)

// The live hub keeps at most one change subscription per tenant per API
// process and fans its events out to the live feeds and the read cache.
// Subscriptions are reference counted: the first acquire subscribes, the last
// release closes the subscription after a linger, so tab reloads and repeated
// cache reads do not churn connections.
//
// Change events are hints only (ids, no row data). Every consumer reloads
// from Postgres; a missed hint only delays a refresh until the safety poll.

const (
	defaultHubLinger = 60 * time.Second
	// hubRetryEvery is how long a signal waits before subscribing again after
	// SubscribeTenant failed or the event stream ended unexpectedly. Feeds poll
	// Postgres at the old interval meanwhile.
	hubRetryEvery = 30 * time.Second
)

// changeSource is the subscription side of the change bus. *sider.Bus is
// adapted by busSource; tests inject a fake.
type changeSource interface {
	SubscribeTenant(ctx context.Context, tenant string) (changeSub, error)
}

// changeSub is one tenant subscription.
type changeSub interface {
	Events() <-chan sider.Event
	Close()
}

// busSource adapts *sider.Bus to changeSource.
type busSource struct{ bus *sider.Bus }

func (b busSource) SubscribeTenant(ctx context.Context, tenant string) (changeSub, error) {
	sub, err := b.bus.SubscribeTenant(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if sub == nil { // never hand out a typed-nil interface
		return nil, errNoSubscription
	}
	return sub, nil
}

type hubError string

func (e hubError) Error() string { return string(e) }

const errNoSubscription = hubError("live hub: no subscription")

// changeListener is called from the hub goroutine for every event of the
// tenant. resync is true when everything must be reloaded (the subscription
// came up again or went down, so hints may have been missed). Listeners must
// not block.
type changeListener func(c changes.Change, resync bool)

// hub owns the per-tenant signals.
type hub struct {
	src    changeSource
	linger time.Duration
	retry  time.Duration

	mu      sync.Mutex
	tenants map[string]*tenantSignal
	closed  bool
	wg      sync.WaitGroup
}

func newHub(src changeSource, linger time.Duration) *hub {
	return &hub{src: src, linger: linger, retry: hubRetryEvery, tenants: map[string]*tenantSignal{}}
}

// tenantSignal is the shared, live view of one tenant's change stream.
type tenantSignal struct {
	h      *hub
	tenant string // changes.TenantKey form

	// guarded by h.mu
	refs      int
	lingerSeq uint64
	lingerTmr *time.Timer
	stopped   bool
	stopCh    chan struct{} // closed by stopLocked

	isLive     atomic.Bool
	generation atomic.Uint64

	lmu       sync.Mutex
	listeners map[uint64]changeListener
	nextID    uint64
}

// live reports whether change hints are currently flowing (after
// EventResync, before EventDown). When false, consumers poll Postgres.
func (ts *tenantSignal) live() bool { return ts != nil && ts.isLive.Load() }

// gen increases on every change, resync and down event of the tenant. A value
// read before a Postgres read identifies the data version that read can at
// best reflect.
func (ts *tenantSignal) gen() uint64 {
	if ts == nil {
		return 0
	}
	return ts.generation.Load()
}

// listen registers fn and returns a function that removes it.
func (ts *tenantSignal) listen(fn changeListener) (cancel func()) {
	ts.lmu.Lock()
	ts.nextID++
	id := ts.nextID
	ts.listeners[id] = fn
	ts.lmu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			ts.lmu.Lock()
			delete(ts.listeners, id)
			ts.lmu.Unlock()
		})
	}
}

func (ts *tenantSignal) notify(c changes.Change, resync bool) {
	ts.lmu.Lock()
	defer ts.lmu.Unlock()
	for _, fn := range ts.listeners {
		fn(c, resync)
	}
}

// acquire returns the tenant's signal (subscribing on first use) and a
// release func. release is idempotent.
func (h *hub) acquire(tenant string) (*tenantSignal, func()) {
	key := changes.TenantKey(tenant)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		// After Close: a signal that is never live, so callers poll Postgres.
		return &tenantSignal{h: h, tenant: key, listeners: map[uint64]changeListener{}}, func() {}
	}
	ts := h.tenants[key]
	if ts == nil {
		ts = &tenantSignal{h: h, tenant: key, stopCh: make(chan struct{}), listeners: map[uint64]changeListener{}}
		h.tenants[key] = ts
		h.wg.Add(1)
		go ts.run()
	}
	ts.refs++
	if ts.lingerTmr != nil {
		ts.lingerTmr.Stop()
		ts.lingerTmr = nil
		ts.lingerSeq++
	}
	var once sync.Once
	return ts, func() { once.Do(func() { h.release(ts) }) }
}

func (h *hub) release(ts *tenantSignal) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ts.stopped {
		return
	}
	ts.refs--
	if ts.refs > 0 {
		return
	}
	if h.linger <= 0 {
		h.stopLocked(ts)
		return
	}
	ts.lingerSeq++
	seq := ts.lingerSeq
	ts.lingerTmr = time.AfterFunc(h.linger, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if ts.refs == 0 && ts.lingerSeq == seq && !ts.stopped {
			h.stopLocked(ts)
		}
	})
}

// stopLocked removes ts from the hub and stops its goroutine. h.mu held.
func (h *hub) stopLocked(ts *tenantSignal) {
	if ts.stopped {
		return
	}
	ts.stopped = true
	if ts.lingerTmr != nil {
		ts.lingerTmr.Stop()
		ts.lingerTmr = nil
	}
	if h.tenants[ts.tenant] == ts {
		delete(h.tenants, ts.tenant)
	}
	close(ts.stopCh)
}

// size returns the number of subscribed tenants (tests).
func (h *hub) size() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.tenants)
}

// close stops every subscription and waits for the hub goroutines (bounded).
func (h *hub) close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	for _, ts := range h.tenants {
		h.stopLocked(ts)
	}
	h.mu.Unlock()
	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
}

// run subscribes and translates events until the signal is stopped.
func (ts *tenantSignal) run() {
	defer ts.h.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-ts.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		sub, err := ts.h.src.SubscribeTenant(ctx, ts.tenant)
		if err == nil && sub != nil {
			ts.consume(sub)
			sub.Close()
			if ts.markDown() {
				ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
			}
		}
		select {
		case <-ts.stopCh:
			return
		case <-time.After(ts.h.retry):
		}
	}
}

// markDown sets live=false and bumps gen; it reports whether it was live.
func (ts *tenantSignal) markDown() bool {
	was := ts.isLive.Swap(false)
	ts.generation.Add(1)
	return was
}

// consume reads events until the subscription ends or the signal stops.
func (ts *tenantSignal) consume(sub changeSub) {
	events := sub.Events()
	if events == nil {
		return
	}
	for {
		select {
		case <-ts.stopCh:
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			switch ev.Kind {
			case sider.EventChange:
				c := ev.Change
				// Defense in depth: the channel name already scopes the tenant.
				if c.Tenant != "" && changes.TenantKey(c.Tenant) != ts.tenant {
					continue
				}
				c.Tenant = ts.tenant
				ts.generation.Add(1)
				ts.notify(c, false)
			case sider.EventResync:
				ts.isLive.Store(true)
				ts.generation.Add(1)
				ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
			case sider.EventDown:
				ts.isLive.Store(false)
				ts.generation.Add(1)
				ts.notify(changes.Change{Tenant: ts.tenant, AllSessions: true}, true)
			}
		}
	}
}
