package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/changes"
)

// Read cache for /live-snapshot and /dashboard (Sider-backed path only).
//
// Per tenant, in process memory only (snapshots hold PII and never go into
// Sider). An entry is served only while the tenant's change signal is live,
// its gen equals the signal's current gen, and it is younger than cacheTTL.
// The gen is read BEFORE the Postgres reads that fill the entry, so a change
// committed during the build bumps gen and the (possibly stale) entry is
// never served. Payloads are identical for every role today; if a read ever
// becomes role-dependent, the key MUST include the role.

const defaultCacheMaxTenants = 4096

type cacheEntry struct {
	gen  uint64
	at   time.Time
	snap LiveOrchestrationSnapshot
}

type readCache struct {
	mu      sync.Mutex
	max     int
	ttl     time.Duration // eviction age; serving uses liveConfig.cacheTTL
	entries map[string]cacheEntry
}

func newReadCache(max int) *readCache {
	return &readCache{max: max, ttl: defaultLiveConfig().cacheTTL, entries: map[string]cacheEntry{}}
}

func (c *readCache) get(tenant string) (cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[tenant]
	return e, ok
}

// store records snap for tenant under gen unless a newer entry exists.
func (c *readCache) store(tenant string, gen uint64, snap LiveOrchestrationSnapshot) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.entries[tenant]; ok && old.gen > gen {
		return
	}
	if _, ok := c.entries[tenant]; !ok {
		// New tenant: drop expired entries (they can never be served), then
		// the oldest one if still at the bound.
		for k, e := range c.entries {
			if now.Sub(e.at) >= c.ttl {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= c.max {
			var oldestK string
			var oldest time.Time
			for k, e := range c.entries {
				if oldestK == "" || e.at.Before(oldest) {
					oldestK, oldest = k, e.at
				}
			}
			delete(c.entries, oldestK)
		}
	}
	c.entries[tenant] = cacheEntry{gen: gen, at: now, snap: snap}
}

func (c *readCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// cachedLive returns the tenant's live snapshot from the cache when it is
// provably current, else builds it (shared per tenant+gen).
func (lv *liveState) cachedLive(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, error) {
	tenant = changes.TenantKey(tenant)
	// The request holds a signal ref; the hub linger keeps the tenant
	// subscribed between requests.
	sig, release := lv.hub.acquire(tenant)
	defer release()
	if sig.live() {
		if e, ok := lv.cache.get(tenant); ok && e.gen == sig.gen() && time.Since(e.at) < lv.cfg.cacheTTL {
			return e.snap, nil
		}
	}
	snap, _, err := lv.buildLiveShared(ctx, tenant)
	return snap, err
}

// liveSnapshotCached serves /live-snapshot from the read cache. It reports
// false on any cache-path error so the caller runs the old code path.
func (s *Server) liveSnapshotCached(w http.ResponseWriter, r *http.Request) bool {
	snap, err := s.live.cachedLive(r.Context(), r.PathValue("tenant"))
	if err != nil {
		return false
	}
	snap.ServerTime = time.Now().UTC()
	writeJSON(w, 200, snap)
	return true
}

// dashboardCached serves /dashboard (same JSON as Store.Dashboard) from the
// read cache. It reports false on any cache-path error.
func (s *Server) dashboardCached(w http.ResponseWriter, r *http.Request) bool {
	snap, err := s.live.cachedLive(r.Context(), r.PathValue("tenant"))
	if err != nil {
		return false
	}
	writeJSON(w, 200, snap.Dashboard)
	return true
}
