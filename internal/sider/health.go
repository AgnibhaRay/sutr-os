package sider

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

// breaker skips commands for a while after an error so an outage costs each
// caller nothing instead of a full timeout (and a pool slot held by a dial).
// Backoff starts at breakerMin and doubles per failed probe up to breakerMax;
// any success closes it. Once the backoff has passed, exactly one caller (the
// probe) is let through; the others keep skipping until it reports.
type breaker struct {
	mu        sync.Mutex
	backoff   time.Duration // 0 = closed
	openUntil time.Time
	probing   bool
}

// open reports whether commands are currently skipped, without claiming the
// probe.
func (k *breaker) open() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.backoff > 0 && (k.probing || time.Now().Before(k.openUntil))
}

// begin reports whether a command may run now, and whether it is the probe.
func (k *breaker) begin() (ok, probe bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.backoff == 0 {
		return true, false
	}
	if k.probing || time.Now().Before(k.openUntil) {
		return false, false
	}
	k.probing = true
	return true, true
}

// tripped reports whether a failure has not yet been followed by a success,
// whether or not the backoff has passed.
func (k *breaker) tripped() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.backoff > 0
}

func (k *breaker) success() {
	k.mu.Lock()
	k.backoff, k.probing = 0, false
	k.mu.Unlock()
}

// failure opens the breaker. Only a failed probe (or the first failure)
// escalates the backoff, so a burst of in-flight failures does not jump
// straight to breakerMax.
func (k *breaker) failure(probe bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	switch {
	case k.backoff == 0:
		k.backoff = breakerMin
	case probe:
		k.backoff = min(2*k.backoff, breakerMax)
	default:
		return // already open; an older in-flight command failing adds nothing
	}
	k.openUntil = time.Now().Add(k.backoff)
	k.probing = false
}

// abandon releases a claimed probe without a verdict.
func (k *breaker) abandon(probe bool) {
	if !probe {
		return
	}
	k.mu.Lock()
	k.probing = false
	k.mu.Unlock()
}

// stateLog logs transitions of a two-state health signal (down/up), at most
// once per `every`. A transition that falls inside the quiet period is not
// lost: the latest state is logged when the period ends, if it still differs
// from the last state logged. It never logs per request.
type stateLog struct {
	mu      sync.Mutex
	every   time.Duration
	emit    func(down bool, n int, err error)
	count   int   // add: number of members down (state = count > 0)
	down    bool  // current state
	err     error // latest error while down
	logged  bool  // last state logged (initially up)
	lastAt  time.Time
	timer   *time.Timer
	stopped bool
}

// set records the current state.
func (s *stateLog) set(down bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !down && !s.down && !s.logged {
		return // fast path: healthy and nothing pending
	}
	s.down = down
	if down {
		s.err = err
	}
	s.flushLocked()
}

// add changes the number of members that are down; the state is down while
// any member is.
func (s *stateLog) add(delta int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count = max(0, s.count+delta)
	s.down = s.count > 0
	if delta > 0 && err != nil {
		s.err = err
	}
	s.flushLocked()
}

// drop removes a member that is down without counting it as a recovery: a
// subscription closed during an outage must not log "live again". When the
// last down member goes, the state becomes up but nothing is logged and any
// pending line is cancelled; a "down" line already logged stays standing
// until up (a later subscription going live) or add reports the recovery.
func (s *stateLog) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count = max(0, s.count-1)
	if s.count > 0 {
		return
	}
	s.down, s.err = false, nil
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

// up reports that a member is live. With no member down it logs a standing
// "down" line's recovery (rate limited as usual); otherwise it does nothing.
func (s *stateLog) up() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.count > 0 || (!s.down && !s.logged) {
		return
	}
	s.down = false
	s.flushLocked()
}

func (s *stateLog) flushLocked() {
	if s.stopped || s.down == s.logged {
		return
	}
	wait := s.every - time.Since(s.lastAt)
	if s.lastAt.IsZero() || wait <= 0 {
		s.logged, s.lastAt = s.down, time.Now()
		s.emit(s.down, s.count, s.err)
		return
	}
	if s.timer == nil {
		s.timer = time.AfterFunc(wait, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.timer = nil
			s.flushLocked()
		})
	}
}

func (s *stateLog) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

func (b *Bus) logCmdState(down bool, _ int, err error) {
	if down {
		b.log.Warn("sider unreachable; continuing without it (Postgres only, rate limits open)",
			"class", errClass(err), "err", redactText(err, b.token))
		return
	}
	b.log.Info("sider reachable again")
}

func (b *Bus) logSubState(down bool, n int, err error) {
	if down {
		b.log.Warn("sider subscriptions down; live views poll Postgres",
			"subscriptions_down", n, "class", errClass(err), "err", redactText(err, b.token))
		return
	}
	b.log.Info("sider subscriptions live again")
}

// errClass names the kind of failure for logs.
func errClass(err error) string {
	var srv client.ServerError
	var ne net.Error
	switch {
	case err == nil:
		return "unknown"
	case strings.Contains(err.Error(), "authentication failed"):
		return "auth"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, client.ErrClosed):
		return "closed"
	case errors.Is(err, client.ErrProtocol):
		return "protocol"
	case errors.As(err, &srv):
		return "server"
	}
	return "network"
}

// redactText returns err's text with the token removed. The Sider client
// never puts the token in an error, but this keeps it that way.
func redactText(err error, token string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if token != "" {
		msg = strings.ReplaceAll(msg, token, "[redacted]")
	}
	return msg
}

// redactErr returns err unchanged unless its text contains the token.
func redactErr(err error, token string) error {
	if err == nil || token == "" || !strings.Contains(err.Error(), token) {
		return err
	}
	return redacted{msg: redactText(err, token), err: err}
}

type redacted struct {
	msg string
	err error
}

func (r redacted) Error() string { return r.msg }

// Is keeps errors.Is working for sentinel checks without exposing the text.
func (r redacted) Is(target error) bool { return errors.Is(r.err, target) }
