// Package harness implements intent-scoped agent harnesses around the Kedon
// factory engine. Instead of handing one orchestrator a "big bag of 30 tools",
// every request is classified into a concrete intent and dispatched to a tight
// cockpit with:
//  1. Sender-role RBAC (Layer 0 auth)
//  2. Pre-hydrated, scoped Postgres context (zero context bloat)
//  3. A least-privilege read-only tool allowlist (defeats indirect prompt injection)
//  4. Bounded steps + deterministic verifier + offline fallback
//  5. Append-only telemetry in harness_runs for production evals & security audits
package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// Intent is the routed mission for a harness call.
type Intent string

const (
	IntentQuoteCheck     Intent = "QUOTE_CHECK"
	IntentLeakAudit      Intent = "LEAK_AUDIT"
	IntentProductionPlan Intent = "PRODUCTION_PLAN"
	IntentStockCheck     Intent = "STOCK_CHECK"
)

// ErrForbidden is returned when a sender role tries to invoke a harness above its privileges.
var ErrForbidden = errors.New("harness: sender role not authorized for this intent")

// AskRequest is a natural-language question or command to Kedon.
type AskRequest struct {
	TenantID   string `json:"tenant_id"`
	SenderRole string `json:"sender_role"` // owner | manager | karigar
	Prompt     string `json:"prompt"`
}

// AskResponse is the verified, auditable answer from the selected harness.
type AskResponse struct {
	Harness          string       `json:"harness"`
	Intent           Intent       `json:"intent"`
	Answer           string       `json:"answer"`
	Highlights       []string     `json:"highlights,omitempty"`
	Data             any          `json:"data,omitempty"`
	ToolsAllowed     []string     `json:"tools_allowed"`
	ToolsCalled      []string     `json:"tools_called"`
	BlockedTools     []string     `json:"blocked_tools"`
	Trace            []agent.Step `json:"trace,omitempty"`
	Steps            int          `json:"steps"`
	LatencyMs        int          `json:"latency_ms"`
	PromptTokens     int          `json:"prompt_tokens,omitempty"`
	CompletionTokens int          `json:"completion_tokens,omitempty"`
	TotalTokens      int          `json:"total_tokens,omitempty"`
	Source           string       `json:"source"`
	Verified         bool         `json:"verified"`
}

// VerifiedOutput is produced by a harness's deterministic verifier or offline fallback.
type VerifiedOutput struct {
	Answer     string
	Highlights []string
	Data       any
	Verified   bool
}

// Spec declaratively defines one intent-scoped agent harness.
type Spec struct {
	Name          string
	Intent        Intent
	AllowedRoles  []string
	SystemPrompt  string
	MaxSteps      int
	Timeout       time.Duration
	Tools         func(tenantID string) []agent.Tool
	ContextLoader func(ctx context.Context, tenantID, prompt string) (summary string, hydrated any, err error)
	Verify        func(rawLLM string, hydrated any) (VerifiedOutput, bool)
	Fallback      func(ctx context.Context, tenantID, prompt string, hydrated any) (VerifiedOutput, error)
}

// Engine routes incoming requests to their intent-scoped harness and enforces
// RBAC, tool allowlists, step caps, verification, and telemetry.
type Engine struct {
	Store  *ledger.Store
	Runner *agent.Runner
	Specs  map[Intent]Spec
}

// NewEngine builds the production Kedon harness engine with all 4 factory harnesses.
func NewEngine(store *ledger.Store, runner *agent.Runner) *Engine {
	e := &Engine{Store: store, Runner: runner, Specs: map[Intent]Spec{}}
	for _, sp := range e.defaultSpecs() {
		e.Specs[sp.Intent] = sp
	}
	return e
}

// ClassifyIntent is the Router Harness: maps English, Hinglish, or Hindi
// prompts onto one strict Intent enum (never returns arbitrary tool names).
func ClassifyIntent(prompt string) Intent {
	low := strings.ToLower(prompt)
	switch {
	case containsAny(low, "can we take", "buyer wants", "quote", "price", "margin", "profit", "kurtas by", "shirts by", "order for", "kitna milega", "le sakte"):
		return IntentQuoteCheck
	case containsAny(low, "losing money", "leak", "loss", "duplicate", "short return", "rework", "paisa", "nuksan", "ghata", "waste", "audit", "money"):
		return IntentLeakAudit
	case containsAny(low, "stock", "fabric", "meters", "kapda", "cambric", "cotton", "warehouse", "inventory", "reorder", "kitna bacha"):
		return IntentStockCheck
	default:
		return IntentProductionPlan
	}
}

// Ask routes the prompt, enforces RBAC and least-privilege tools, verifies the
// output deterministically, and records immutable telemetry.
func (e *Engine) Ask(ctx context.Context, req AskRequest) (AskResponse, error) {
	start := time.Now()
	if strings.TrimSpace(req.Prompt) == "" {
		return AskResponse{}, errors.New("prompt is required")
	}
	// Fail-closed Layer 0 RBAC: empty/missing sender_role is NEVER upgraded to owner.
	role := strings.ToLower(strings.TrimSpace(req.SenderRole))
	intent := ClassifyIntent(req.Prompt)
	spec, ok := e.Specs[intent]
	if !ok {
		return AskResponse{}, fmt.Errorf("no harness registered for intent %q", intent)
	}

	if role == "" || (len(spec.AllowedRoles) > 0 && !slices.Contains(spec.AllowedRoles, role)) {
		if e.Store != nil {
			_ = e.Store.RecordHarnessRun(ctx, ledger.HarnessRun{
				TenantID: req.TenantID, HarnessName: spec.Name, Intent: string(intent),
				SenderRole: role, Prompt: req.Prompt, Answer: "RBAC_DENIED",
				BlockedTools: []string{"rbac_denied"}, LatencyMs: int(time.Since(start).Milliseconds()),
				Source: "rbac-guard", Verified: false,
			})
		}
		return AskResponse{}, fmt.Errorf("%w: role %q cannot invoke %s", ErrForbidden, role, spec.Name)
	}

	timeout := spec.Timeout
	if timeout <= 0 {
		timeout = 25 * time.Second
	}
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Step 1: Hydrate ONLY the scoped context for this intent.
	var ctxText string
	var hydrated any
	if spec.ContextLoader != nil {
		var err error
		ctxText, hydrated, err = spec.ContextLoader(hctx, req.TenantID, req.Prompt)
		if err != nil {
			return AskResponse{}, err
		}
	}

	var tools []agent.Tool
	if spec.Tools != nil {
		tools = spec.Tools(req.TenantID)
	}
	allowedNames := make([]string, 0, len(tools))
	allowedSet := make(map[string]bool, len(tools))
	for _, t := range tools {
		allowedNames = append(allowedNames, t.Name)
		allowedSet[t.Name] = true
	}

	// Step 2: Run bounded LLM loop if configured, strictly inside the read-only allowlist.
	var (
		out          VerifiedOutput
		trace        []agent.Step
		usage        agent.Usage
		toolsCalled  []string
		blockedTools []string
		source       = "deterministic"
		gotVerified  bool
	)

	if e.Runner != nil && e.Runner.APIKey != "" {
		r := *e.Runner
		if spec.MaxSteps > 0 {
			r.MaxSteps = spec.MaxSteps
		}
		userPrompt := fmt.Sprintf(
			"<owner_request>\n%s\n</owner_request>\n\n<grounded_factory_context authoritative=\"true\">\n%s\n</grounded_factory_context>",
			req.Prompt, ctxText,
		)
		res, err := r.RunWithUsage(hctx, spec.SystemPrompt, userPrompt, tools)
		trace, usage = res.Trace, res.Usage
		for _, st := range res.Trace {
			if allowedSet[st.Tool] {
				toolsCalled = append(toolsCalled, st.Tool)
			} else {
				blockedTools = append(blockedTools, st.Tool)
			}
		}
		// Security invariant: if the LLM attempted ANY non-allowlisted tool
		// (indirect prompt injection), NEVER trust its text output — force the
		// deterministic grounded fallback.
		if err == nil && len(blockedTools) == 0 && spec.Verify != nil {
			if v, ok := spec.Verify(res.Content, hydrated); ok {
				out, gotVerified = v, true
				source = "llm:" + r.Model
			} else {
				source = "deterministic(verifier-fallback)"
			}
		}
	}

	// Step 3: Deterministic fallback (offline mode, LLM outage, blocked tool, or failed verification).
	if !gotVerified {
		var err error
		out, err = spec.Fallback(hctx, req.TenantID, req.Prompt, hydrated)
		if err != nil {
			return AskResponse{}, err
		}
		if len(blockedTools) > 0 {
			source = "deterministic(guard-fallback)"
		}
	}

	latencyMs := int(time.Since(start).Milliseconds())
	resp := AskResponse{
		Harness:          spec.Name,
		Intent:           intent,
		Answer:           out.Answer,
		Highlights:       out.Highlights,
		Data:             out.Data,
		ToolsAllowed:     allowedNames,
		ToolsCalled:      nonNilSlice(toolsCalled),
		BlockedTools:     nonNilSlice(blockedTools),
		Trace:            trace,
		Steps:            len(trace),
		LatencyMs:        latencyMs,
		PromptTokens:     usage.PromptTokens,
		CompletionTokens: usage.CompletionTokens,
		TotalTokens:      usage.TotalTokens,
		Source:           source,
		Verified:         out.Verified,
	}

	// Step 4: Record append-only telemetry for evals & security audits (best-effort if store is nil in unit tests).
	if e.Store != nil {
		_ = e.Store.RecordHarnessRun(ctx, ledger.HarnessRun{
			TenantID: req.TenantID, HarnessName: resp.Harness, Intent: string(resp.Intent),
			SenderRole: role, Prompt: req.Prompt, Answer: resp.Answer,
			ToolsAllowed: resp.ToolsAllowed, ToolsCalled: resp.ToolsCalled, BlockedTools: resp.BlockedTools,
			Steps: resp.Steps, LatencyMs: resp.LatencyMs,
			PromptTokens: resp.PromptTokens, CompletionTokens: resp.CompletionTokens, TotalTokens: resp.TotalTokens,
			Source: resp.Source, Verified: resp.Verified,
		})
	}
	return resp, nil
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func nonNilSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func parseJSONAnswer(raw string) (string, bool) {
	var obj struct {
		Answer string `json:"answer"`
	}
	if json.Unmarshal([]byte(raw), &obj) == nil && strings.TrimSpace(obj.Answer) != "" {
		return strings.TrimSpace(obj.Answer), true
	}
	return "", false
}
