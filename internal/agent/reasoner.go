package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AryaMajumder38/kedon-agent/internal/llm"
)

// Message is one serialized turn in an autonomous agent's conversation history.
type Message struct {
	Role         string          `json:"role"` // user | assistant | tool | system
	Content      string          `json:"content,omitempty"`
	ToolCallID   string          `json:"tool_call_id,omitempty"`
	ToolName     string          `json:"tool_name,omitempty"`
	ToolCalls    []ToolCall      `json:"tool_calls,omitempty"`
	ExtraContent json.RawMessage `json:"extra_content,omitempty"`
}

// ToolCall is one deterministic tool invocation proposed by an LLM turn.
// Always stored as a slice (never a Go map) so Temporal replay order is 100% deterministic.
// ExtraContent preserves provider-specific metadata (e.g. Gemini 3 thought_signature).
type ToolCall struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Args         map[string]any  `json:"args"`
	RawArgs      string          `json:"raw_args,omitempty"`
	ExtraContent json.RawMessage `json:"extra_content,omitempty"`
}

// TurnRequest holds the KV-cache-friendly prompt prefix + fresh state snapshot
// + masked recent history for ONE LLM reasoning turn.
type TurnRequest struct {
	AgentName     string           `json:"agent_name"`
	Goal          string           `json:"goal"`
	SystemPrompt  string           `json:"system_prompt"`
	ContextPrompt string           `json:"context_prompt"`
	Messages      []Message        `json:"messages"`
	ToolDefs      []map[string]any `json:"tool_defs"`
	MaxTokens     int              `json:"max_tokens"`
	TurnNo        int              `json:"turn_no"`
}

// TurnResponse is the durable output of ONE ReasonOneTurn activity.
// Temporal Event History caches this exact response so retries never re-call the LLM.
type TurnResponse struct {
	Content   string     `json:"content"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`
	Usage     Usage      `json:"usage"`
	Model     string     `json:"model"`
	Source    string     `json:"source"`
}

// TurnReasoner performs strictly ONE LLM reasoning step.
type TurnReasoner interface {
	ReasonOneTurn(ctx context.Context, req TurnRequest) (TurnResponse, error)
}

// OpenAITurnReasoner executes one OpenAI-compatible /chat/completions turn
// with a stable KV-cache prefix, Retry-After header parsing, and token usage.
type OpenAITurnReasoner struct {
	BaseURL string
	APIKey  string
	Model   string
	HTTP    *http.Client
}

// ReasonOneTurn calls the configured OpenAI-compatible LLM for one turn.
func (r *OpenAITurnReasoner) ReasonOneTurn(ctx context.Context, req TurnRequest) (TurnResponse, error) {
	if r == nil || r.APIKey == "" {
		return TurnResponse{}, errors.New("agent: LLM API key not configured")
	}
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 2048
	}

	// KV-cache optimization (Manus): static SystemPrompt first, then volatile
	// fresh DB snapshot + goal, then append-only conversation history.
	wireMsgs := make([]chatMsg, 0, len(req.Messages)+2)
	wireMsgs = append(wireMsgs, chatMsg{Role: "system", Content: req.SystemPrompt})
	if req.ContextPrompt != "" {
		wireMsgs = append(wireMsgs, chatMsg{Role: "user", Content: req.ContextPrompt})
	}
	for _, m := range req.Messages {
		cm := chatMsg{
			Role:         m.Role,
			Content:      m.Content,
			ToolCallID:   m.ToolCallID,
			ExtraContent: m.ExtraContent,
		}
		for _, tc := range m.ToolCalls {
			raw := tc.RawArgs
			if raw == "" {
				b, _ := json.Marshal(tc.Args)
				raw = string(b)
			}
			var wtc toolCall
			wtc.ID = tc.ID
			wtc.Type = "function"
			wtc.Function.Name = tc.Name
			wtc.Function.Arguments = raw
			wtc.ExtraContent = tc.ExtraContent
			cm.ToolCalls = append(cm.ToolCalls, wtc)
		}
		wireMsgs = append(wireMsgs, cm)
	}

	payload := map[string]any{
		"messages": wireMsgs,
	}
	llm.ApplyChatCompletionParams(payload, r.BaseURL, r.Model, maxTokens, false)
	if len(req.ToolDefs) > 0 {
		payload["tools"] = req.ToolDefs
	}
	rawReq, _ := json.Marshal(payload)

	hc := r.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(r.BaseURL, "/")+"/chat/completions", bytes.NewReader(rawReq))
	if err != nil {
		return TurnResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+r.APIKey)

	resp, err := hc.Do(httpReq)
	if err != nil {
		return TurnResponse{}, err
	}
	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		return TurnResponse{}, &HTTPError{
			StatusCode: resp.StatusCode,
			Body:       clip(string(rawResp), 240),
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), string(rawResp)),
		}
	}

	var env struct {
		Choices []struct {
			Message chatMsg `json:"message"`
		} `json:"choices"`
		Usage Usage `json:"usage"`
	}
	if err := json.Unmarshal(rawResp, &env); err != nil || len(env.Choices) == 0 {
		return TurnResponse{}, errors.New("agent: invalid LLM response envelope")
	}

	reply := env.Choices[0].Message
	out := TurnResponse{
		Content: stripFences(reply.Content),
		Usage:   env.Usage,
		Model:   r.Model,
		Source:  "llm:" + r.Model,
	}
	for i, wtc := range reply.ToolCalls {
		id := wtc.ID
		if id == "" {
			id = fmt.Sprintf("tc-%d-%d", req.TurnNo, i+1)
		}
		args := map[string]any{}
		if strings.TrimSpace(wtc.Function.Arguments) != "" {
			_ = json.Unmarshal([]byte(wtc.Function.Arguments), &args)
		}
		out.ToolCalls = append(out.ToolCalls, ToolCall{
			ID:           id,
			Name:         wtc.Function.Name,
			Args:         args,
			RawArgs:      wtc.Function.Arguments,
			ExtraContent: wtc.ExtraContent,
		})
	}
	return out, nil
}

var reBodyRetryDelay = regexp.MustCompile(`(?i)(?:retry\s+in\s+|"retryDelay"\s*:\s*")(\d+(?:\.\d+)?)s`)

func parseRetryAfter(h, body string) time.Duration {
	h = strings.TrimSpace(h)
	if h != "" {
		if secs, err := strconv.Atoi(h); err == nil && secs > 0 {
			return min(time.Duration(secs)*time.Second, 60*time.Second)
		}
		if t, err := http.ParseTime(h); err == nil {
			if d := time.Until(t); d > 0 {
				return min(d, 60*time.Second)
			}
		}
	}
	if m := reBodyRetryDelay.FindStringSubmatch(body); len(m) == 2 {
		if secs, err := strconv.ParseFloat(m[1], 64); err == nil && secs > 0 {
			return min(time.Duration(secs*float64(time.Second))+500*time.Millisecond, 60*time.Second)
		}
	}
	return 0
}

// OfflineReasoner drives genuine multi-turn tool-calling missions through
// AutonomousAgentWorkflow when no hosted LLM API key is configured, so local
// demos and offline audits exercise the full Policy + CAS + Tool Ledger runtime.
type OfflineReasoner struct{}

// ReasonOneTurn executes a grounded multi-turn heuristic policy loop.
func (OfflineReasoner) ReasonOneTurn(_ context.Context, req TurnRequest) (TurnResponse, error) {
	goalLow := strings.ToLower(req.Goal)
	// Turn 1: Always inspect live factory state via Tier-0 read tools first.
	if req.TurnNo == 1 {
		switch req.AgentName {
		case "procurement":
			return TurnResponse{
				ToolCalls: []ToolCall{
					{ID: "off-1-stock", Name: "get_fabric_stock", Args: map[string]any{}},
					{ID: "off-1-pos", Name: "list_purchase_orders", Args: map[string]any{}},
				},
				Model: "offline-agent", Source: "offline-reasoner",
			}, nil
		case "ops":
			return TurnResponse{
				ToolCalls: []ToolCall{
					{ID: "off-1-lots", Name: "list_open_lots", Args: map[string]any{"limit": 10}},
					{ID: "off-1-tailors", Name: "list_karigars", Args: map[string]any{"role": "tailor"}},
				},
				Model: "offline-agent", Source: "offline-reasoner",
			}, nil
		case "comms":
			return TurnResponse{
				ToolCalls: []ToolCall{
					{ID: "off-1-lots", Name: "list_open_lots", Args: map[string]any{"limit": 10}},
					{ID: "off-1-ctx", Name: "read_shared_context", Args: map[string]any{}},
				},
				Model: "offline-agent", Source: "offline-reasoner",
			}, nil
		default:
			return TurnResponse{
				ToolCalls: []ToolCall{
					{ID: "off-1-snap", Name: "get_factory_snapshot", Args: map[string]any{}},
					{ID: "off-1-stock", Name: "get_fabric_stock", Args: map[string]any{}},
					{ID: "off-1-ctx", Name: "read_shared_context", Args: map[string]any{}},
				},
				Model: "offline-agent", Source: "offline-reasoner",
			}, nil
		}
	}

	// Turn 2: Act on live observations from Turn 1 via governed writes/delegation.
	if req.TurnNo == 2 {
		switch req.AgentName {
		case "manager":
			if strings.Contains(goalLow, "stock") || strings.Contains(goalLow, "fabric") || strings.Contains(goalLow, "restock") || strings.Contains(goalLow, "po") {
				return TurnResponse{
					ToolCalls: []ToolCall{{
						ID:   "off-2-del-proc",
						Name: "delegate_to_agent",
						Args: map[string]any{
							"target_agent":    "procurement",
							"objective":       "Audit warehouse fabric stock and open POs for: " + req.Goal,
							"boundaries":      "Only raise an in-policy PO if stock is genuinely short and no active PO covers it.",
							"expected_output": "SKU stock summary and any PO raised",
						},
					}},
					Model: "offline-agent", Source: "offline-reasoner",
				}, nil
			}
			if strings.Contains(goalLow, "lot") || strings.Contains(goalLow, "late") || strings.Contains(goalLow, "karigar") || strings.Contains(goalLow, "reassign") {
				return TurnResponse{
					ToolCalls: []ToolCall{{
						ID:   "off-2-del-ops",
						Name: "delegate_to_agent",
						Args: map[string]any{
							"target_agent":    "ops",
							"objective":       "Investigate open/late lots and karigar capacity for: " + req.Goal,
							"boundaries":      "Use CAS expected_version and obey rework <= 10% cap.",
							"expected_output": "Lot recovery actions or recommendation",
						},
					}},
					Model: "offline-agent", Source: "offline-reasoner",
				}, nil
			}

		case "procurement":
			// Inspect stock & PO tool outputs from Turn 1; if any SKU is low and not covered by an active PO, raise a PO!
			if sku, needMeters := findLowStockSKUFromMessages(req.Messages); sku != "" {
				return TurnResponse{
					ToolCalls: []ToolCall{{
						ID:   "off-2-po",
						Name: "raise_purchase_order",
						Args: map[string]any{
							"sku":           sku,
							"meters":        needMeters,
							"supplier_name": "Surat Textile Mills",
							"reason":        "Autonomous replenishment after inspecting stock & open POs",
						},
					}},
					Model: "offline-agent", Source: "offline-reasoner",
				}, nil
			}

		case "comms":
			calls := []ToolCall{{
				ID:   "off-2-ctx",
				Name: "publish_shared_context_cas",
				Args: map[string]any{
					"scope":            "company",
					"key":              "comms_inbound_issue",
					"severity":         "WARN",
					"summary":          "Logged inbound WhatsApp disruption for ops recovery: " + clip(req.Goal, 140),
					"expected_version": -1,
				},
			}}
			if strings.Contains(goalLow, "machine") || strings.Contains(goalLow, "shift") || strings.Contains(goalLow, "broken") {
				calls = append(calls, ToolCall{
					ID:   "off-2-del-ops",
					Name: "delegate_to_agent",
					Args: map[string]any{
						"target_agent":    "ops",
						"objective":       "Karigar reported floor disruption: " + clip(req.Goal, 160),
						"boundaries":      "Inspect open lots & healthy low-rework backups; split or reassign only with CAS expected_version.",
						"expected_output": "Recovery action or escalation summary",
					},
				})
			}
			return TurnResponse{ToolCalls: calls, Model: "offline-agent", Source: "offline-reasoner"}, nil

		case "finance":
			return TurnResponse{
				ToolCalls: []ToolCall{{
					ID:   "off-2-fin-ctx",
					Name: "publish_shared_context_cas",
					Args: map[string]any{
						"scope":            "company",
						"key":              "finance_audit_alert",
						"severity":         "CRITICAL",
						"summary":          "FinanceControllerAgent audited alert: " + clip(req.Goal, 140),
						"expected_version": -1,
					},
				}},
				Model: "offline-agent", Source: "offline-reasoner",
			}, nil
		}
	}

	// Final turn: synthesize grounded observations from tool messages.
	var observed []string
	for _, m := range req.Messages {
		if m.Role == "tool" && m.Content != "" {
			observed = append(observed, fmt.Sprintf("%s -> %s", m.ToolName, clip(m.Content, 160)))
		}
	}
	answer := fmt.Sprintf("[%s autonomous offline synthesis] Completed mission %q after inspecting live factory state (%d tool observations). Set KEDON_LLM_API_KEY to enable full probabilistic multi-turn LLM reasoning.",
		req.AgentName, clip(req.Goal, 100), len(observed))
	return TurnResponse{
		Content: answer,
		Model:   "offline-agent",
		Source:  "offline-reasoner",
	}, nil
}

// ScriptedReasoner is a thread-safe deterministic TurnReasoner for CI tests
// verifying self-correction, CAS conflicts, HITL replanning, and CaMeL guards.
type ScriptedReasoner struct {
	mu    sync.Mutex
	turns []func(req TurnRequest) TurnResponse
	calls int
}

// NewScriptedReasoner builds a test TurnReasoner from per-turn response functions.
func NewScriptedReasoner(turns ...func(req TurnRequest) TurnResponse) *ScriptedReasoner {
	return &ScriptedReasoner{turns: turns}
}

// ReasonOneTurn returns the next scripted response deterministically.
func (s *ScriptedReasoner) ReasonOneTurn(_ context.Context, req TurnRequest) (TurnResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := s.calls
	s.calls++
	if idx < len(s.turns) {
		return s.turns[idx](req), nil
	}
	return TurnResponse{Content: "Mission complete.", Model: "scripted-test", Source: "scripted"}, nil
}

func findLowStockSKUFromMessages(msgs []Message) (string, float64) {
	activePOs := map[string]bool{}
	type stockRow struct {
		SKU             string  `json:"sku"`
		AvailableMeters float64 `json:"available_meters"`
		ReorderPoint    float64 `json:"reorder_point_meters"`
		LowStock        bool    `json:"low_stock"`
	}
	var stocks []stockRow
	for _, m := range msgs {
		if m.Role != "tool" {
			continue
		}
		var env struct {
			Result json.RawMessage `json:"result"`
		}
		if json.Unmarshal([]byte(m.Content), &env) != nil || len(env.Result) == 0 {
			continue
		}
		if m.ToolName == "list_purchase_orders" {
			var pos []struct {
				SKU    string `json:"sku"`
				Status string `json:"status"`
			}
			if json.Unmarshal(env.Result, &pos) == nil {
				for _, p := range pos {
					if p.Status == "ORDERED" || p.Status == "NEEDS_APPROVAL" {
						activePOs[p.SKU] = true
					}
				}
			}
		}
		if m.ToolName == "get_fabric_stock" {
			_ = json.Unmarshal(env.Result, &stocks)
		}
	}
	for _, st := range stocks {
		if (st.LowStock || st.AvailableMeters <= st.ReorderPoint) && !activePOs[st.SKU] {
			return st.SKU, 300
		}
	}
	return "", 0
}
