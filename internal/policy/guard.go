package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// Loop detection outcomes.
const (
	LoopOK          = "OK"
	LoopWarnReplan  = "WARN_REPLAN"
	LoopTripBreaker = "TRIP_BREAKER"
)

// CanonicalArgsHash computes a deterministic SHA-256 fingerprint over
// (toolName, sorted canonical JSON args) for loop detection & deduplication.
// Go's encoding/json marshals map keys in lexicographical order deterministically.
func CanonicalArgsHash(toolName string, args map[string]any) string {
	b, err := json.Marshal(args)
	if err != nil {
		b = []byte("{}")
	}
	sum := sha256.Sum256([]byte(toolName + "|" + string(b)))
	return hex.EncodeToString(sum[:16])
}

// DeterministicIdemKey derives a replay-safe idempotency key from
// (workflowID, turnNo, toolCallID) so Temporal retries never double-write.
func DeterministicIdemKey(workflowID string, turnNo int, toolCallID string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%s", workflowID, turnNo, toolCallID)))
	return "tool:" + hex.EncodeToString(sum[:16])
}

// DeterministicGoalIdemKey scopes tool idempotency across persistent entity
// generations, sequential goals, call index, and canonical args hash so even
// LLM providers that omit tool_call_id never collide across separate goals.
func DeterministicGoalIdemKey(workflowID string, runGen, goalIdx, turnNo, callIdx int, toolCallID, argsHash string) string {
	idPart := toolCallID
	if idPart == "" {
		idPart = fmt.Sprintf("idx%d:%s", callIdx, argsHash)
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:g%d:m%d:t%d:%s", workflowID, runGen, goalIdx, turnNo, idPart)))
	return "tool:" + hex.EncodeToString(sum[:16])
}

// LoopDetector is a deterministic, JSON-serializable sliding window detector
// carried inside Temporal AgentState to stop identical repeats and A->B->A->B
// oscillation spirals.
type LoopDetector struct {
	WindowSize int      `json:"window_size"`
	Recent     []string `json:"recent,omitempty"`
}

// Observe records a tool-call fingerprint and returns LoopOK, LoopWarnReplan,
// or LoopTripBreaker.
func (l *LoopDetector) Observe(fingerprint string) (int, string) {
	win := l.WindowSize
	if win <= 0 {
		win = 12
	}
	l.Recent = append(l.Recent, fingerprint)
	if len(l.Recent) > win {
		l.Recent = l.Recent[len(l.Recent)-win:]
	}

	count := 0
	for _, fp := range l.Recent {
		if fp == fingerprint {
			count++
		}
	}
	if count >= 3 {
		return count, LoopTripBreaker
	}
	// Detect 2-step oscillation: A, B, A, B
	n := len(l.Recent)
	if n >= 4 && l.Recent[n-1] == l.Recent[n-3] && l.Recent[n-2] == l.Recent[n-4] && l.Recent[n-1] != l.Recent[n-2] {
		return 2, LoopTripBreaker
	}
	if count == 2 {
		return count, LoopWarnReplan
	}
	return count, LoopOK
}

// CircuitState represents a per-tool circuit breaker state.
type CircuitState string

const (
	CircuitClosed   CircuitState = "CLOSED"
	CircuitOpen     CircuitState = "OPEN"
	CircuitHalfOpen CircuitState = "HALF_OPEN"
)

type toolCircuit struct {
	state       CircuitState
	failures    int
	openedAt    time.Time
	lastFailure time.Time
}

// CircuitBreaker protects agents from cascading stalls when an upstream tool
// dependency (DB, WhatsApp gateway, supplier API) repeatedly fails.
type CircuitBreaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	now       func() time.Time
	circuits  map[string]*toolCircuit
}

// NewCircuitBreaker constructs a per-tool circuit breaker with safe defaults.
func NewCircuitBreaker(threshold int, cooldown time.Duration) *CircuitBreaker {
	if threshold <= 0 {
		threshold = 3
	}
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	return &CircuitBreaker{
		threshold: threshold,
		cooldown:  cooldown,
		now:       time.Now,
		circuits:  map[string]*toolCircuit{},
	}
}

// Allow reports whether calls to toolName may proceed (and its current state).
func (cb *CircuitBreaker) Allow(toolName string) (bool, CircuitState) {
	if cb == nil {
		return true, CircuitClosed
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	c, ok := cb.circuits[toolName]
	if !ok {
		return true, CircuitClosed
	}
	if c.state == CircuitOpen {
		if cb.now().Sub(c.openedAt) >= cb.cooldown {
			c.state = CircuitHalfOpen
			return true, CircuitHalfOpen
		}
		return false, CircuitOpen
	}
	return true, c.state
}

// RecordSuccess resets the circuit to CLOSED.
func (cb *CircuitBreaker) RecordSuccess(toolName string) {
	if cb == nil {
		return
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	delete(cb.circuits, toolName)
}

// RecordFailure increments failure count and opens the circuit once threshold is hit.
func (cb *CircuitBreaker) RecordFailure(toolName string) CircuitState {
	if cb == nil {
		return CircuitClosed
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	now := cb.now()
	c, ok := cb.circuits[toolName]
	if !ok {
		c = &toolCircuit{state: CircuitClosed}
		cb.circuits[toolName] = c
	}
	// Reset stale failure window after 2x cooldown.
	if !c.lastFailure.IsZero() && now.Sub(c.lastFailure) > cb.cooldown*2 {
		c.failures = 0
	}
	c.failures++
	c.lastFailure = now
	if c.state == CircuitHalfOpen || c.failures >= cb.threshold {
		c.state = CircuitOpen
		c.openedAt = now
	}
	return c.state
}
