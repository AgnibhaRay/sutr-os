package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// FactoryAgents wraps the bounded LLM runner and the read-only Postgres toolset.
type FactoryAgents struct {
	Store  *ledger.Store
	Runner *Runner
}

// TriageRequest asks the Exception Triage Agent to investigate a late lot.
type TriageRequest struct {
	TenantID    string      `json:"tenant_id"`
	LotCode     string      `json:"lot_code"`
	Stage       string      `json:"stage"`
	Role        string      `json:"role"`
	KarigarName string      `json:"karigar_name"`
	Unit        domain.Unit `json:"unit"`
	Issued      float64     `json:"issued"`
	Returned    float64     `json:"returned"`
	Rejected    float64     `json:"rejected"`
	Chases      int         `json:"chases"`
}

// TriageProposal is a concrete recovery plan proposed by the Exception Triage
// Agent. Deterministic workflow code validates it against Policy before acting.
type TriageProposal struct {
	Action           string  `json:"action"` // extend | close_short | reassign
	SuggestedKarigar string  `json:"suggested_karigar,omitempty"`
	ExtraDays        int     `json:"extra_days,omitempty"`
	Reason           string  `json:"reason"`
	Confidence       float64 `json:"confidence"`
	Source           string  `json:"source"` // llm:<model> | heuristic
	Trace            []Step  `json:"trace,omitempty"`
}

// CommsRequest asks the Comms / Negotiation Agent to draft a Hinglish message.
type CommsRequest struct {
	TenantID      string `json:"tenant_id"`
	EntityType    string `json:"entity_type"` // karigar | buyer
	RecipientName string `json:"recipient_name"`
	Context       string `json:"context"`
	ChaseNo       int    `json:"chase_no"`
}

// DraftedMessage is a contextual Hinglish WhatsApp draft.
type DraftedMessage struct {
	Body         string `json:"body"`
	MemoriesUsed int    `json:"memories_used"`
	Source       string `json:"source"`
	Trace        []Step `json:"trace,omitempty"`
}

// readOnlyTools builds the strict read-only Postgres tool allowlist for one tenant.
func (f *FactoryAgents) readOnlyTools(tenantID string) []Tool {
	return []Tool{
		{
			Name:        "get_karigar_candidates",
			Description: "List karigars for a role (dyer, tailor, embroiderer, finisher) with capacity, rework history, and live active lot load.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"role": map[string]any{"type": "string"}},
				"required":   []string{"role"},
			},
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var a struct{ Role string }
				_ = json.Unmarshal(args, &a)
				return f.Store.ListCandidates(ctx, tenantID, a.Role)
			},
		},
		{
			Name:        "recall_memories",
			Description: "Recall long-term episodic memories about a karigar, buyer, sku, or the whole factory.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entity_type": map[string]any{"type": "string"},
					"entity_id":   map[string]any{"type": "string"},
				},
			},
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var a struct {
					EntityType string `json:"entity_type"`
					EntityID   string `json:"entity_id"`
				}
				_ = json.Unmarshal(args, &a)
				return f.Store.RecallMemories(ctx, tenantID, a.EntityType, a.EntityID, 6)
			},
		},
		{
			Name:        "get_fabric_stock",
			Description: "List current warehouse fabric SKUs with available and reserved meters.",
			Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
				return f.Store.ListStock(ctx, tenantID)
			},
		},
		{
			Name:        "get_factory_snapshot",
			Description: "Get live counts of active orders, open/late lots, low-stock SKUs, and quality alerts.",
			Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
				return f.Store.FactorySnapshot(ctx, tenantID)
			},
		},
		{
			Name:        "read_shared_context",
			Description: "Read live facts published by sibling agents on the factory Shared Context Blackboard (vendor risks, low stock, delays, PO status).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"scopes": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
			},
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var a struct{ Scopes []string }
				_ = json.Unmarshal(args, &a)
				return f.Store.ReadSharedContext(ctx, tenantID, a.Scopes, 15)
			},
		},
		{
			Name:        "read_agent_messages",
			Description: "Read recent inter-agent handoffs and communications across Sales, Fabric, Purchase, People, Finance, and Manager.",
			Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
				return f.Store.ListAgentMessages(ctx, tenantID, "", 15)
			},
		},
	}
}

const triageSystemPrompt = `You are Kedon's Exception Triage Agent for an Indian garment factory.
A work order lot is overdue. First inspect karigar candidates and long-term memories using your read-only tools.
Then return ONLY a JSON object with:
{
  "action": "extend" | "close_short" | "reassign",
  "suggested_karigar": string (only if action is "reassign", must be a real name from get_karigar_candidates),
  "extra_days": integer (1-3 if action is "extend"),
  "reason": one crisp sentence grounded in the tool data,
  "confidence": number between 0 and 1
}
Never invent karigar names or numbers.`

// TriageLateLot investigates a late lot using bounded read-only tool calls and
// returns a grounded proposal. Transient 429/5xx LLM errors are propagated on
// early attempts (when propagateTransient is true) so Temporal retries before
// falling back to heuristics.
func (f *FactoryAgents) TriageLateLot(ctx context.Context, req TriageRequest) (TriageProposal, error) {
	return f.TriageLateLotWithRetry(ctx, req, false)
}

// TriageLateLotWithRetry allows Temporal activities to retry transient LLM
// errors on early attempts before degrading gracefully to heuristics.
func (f *FactoryAgents) TriageLateLotWithRetry(ctx context.Context, req TriageRequest, propagateTransient bool) (TriageProposal, error) {
	remaining := req.Issued - req.Returned - req.Rejected
	if f.Runner != nil && f.Runner.APIKey != "" {
		user := fmt.Sprintf(
			"Lot %s (%s stage, role=%s) with %s is overdue after %d reminders. Issued=%v, Returned=%v, Rejected=%v, Missing=%v %s. Investigate candidates and memories, then propose the best action.",
			req.LotCode, req.Stage, req.Role, req.KarigarName, req.Chases, req.Issued, req.Returned, req.Rejected, remaining, req.Unit,
		)
		res, err := f.Runner.RunWithUsage(ctx, triageSystemPrompt, user, f.readOnlyTools(req.TenantID))
		if err == nil {
			var p TriageProposal
			if json.Unmarshal([]byte(res.Content), &p) == nil && validTriageAction(p.Action) && p.Reason != "" {
				p.Source = "llm:" + f.Runner.Model
				p.Trace = res.Trace
				return p, nil
			}
		} else {
			slog.Warn("triage LLM failed", "lot", req.LotCode, "err", err)
			var he *HTTPError
			if propagateTransient && errors.As(err, &he) && he.IsRetryable() {
				return TriageProposal{}, err
			}
		}
	}
	return f.heuristicTriage(ctx, req, remaining)
}

func (f *FactoryAgents) heuristicTriage(ctx context.Context, req TriageRequest, remaining float64) (TriageProposal, error) {
	var trace []Step
	cands, _ := f.Store.ListCandidates(ctx, req.TenantID, req.Role)
	trace = append(trace, Step{Step: 1, Tool: "get_karigar_candidates", Args: fmt.Sprintf(`{"role":%q}`, req.Role),
		Result: fmt.Sprintf("%d candidates inspected", len(cands))})

	mems, _ := f.Store.RecallMemories(ctx, req.TenantID, "karigar", req.KarigarName, 4)
	trace = append(trace, Step{Step: 2, Tool: "recall_memories", Args: fmt.Sprintf(`{"entity_id":%q}`, req.KarigarName),
		Result: fmt.Sprintf("%d memories recalled", len(mems))})

	shared, _ := f.Store.ReadSharedContext(ctx, req.TenantID, []string{"company", "lot:" + req.LotCode, "karigar:" + req.KarigarName}, 6)
	trace = append(trace, Step{Step: 3, Tool: "read_shared_context", Args: fmt.Sprintf(`{"scopes":["company","lot:%s","karigar:%s"]}`, req.LotCode, req.KarigarName),
		Result: fmt.Sprintf("%d blackboard entries read", len(shared))})

	// Pick the best alternative karigar with lower rework / load, if one exists.
	var backup *domain.KarigarCandidate
	for i := range cands {
		c := &cands[i]
		if strings.EqualFold(c.Name, req.KarigarName) {
			continue
		}
		if backup == nil || c.ActiveLots < backup.ActiveLots || (c.ActiveLots == backup.ActiveLots && c.ReworkCount < backup.ReworkCount) {
			backup = c
		}
	}

	// If >85% is already returned and a tiny sliver is missing, closing short avoids stalling the whole order.
	returnedRatio := (req.Returned + req.Rejected) / max(req.Issued, 1)
	if returnedRatio >= 0.85 {
		reason := fmt.Sprintf("%.0f%% of lot %s is already back (%s still missing after %d chases); close short so downstream stages don't miss the buyer deadline.",
			returnedRatio*100, req.LotCode, domain.FormatUnits(remaining, req.Unit), req.Chases)
		if backup != nil {
			reason += fmt.Sprintf(" Backup %s (%s) is free if you prefer a top-up lot.", backup.Name, req.Role)
		}
		return TriageProposal{Action: domain.DecisionCloseShort, Reason: reason, Confidence: 0.88, Source: "heuristic", Trace: trace}, nil
	}
	if backup != nil && backup.ActiveLots == 0 {
		return TriageProposal{
			Action:           "reassign",
			SuggestedKarigar: backup.Name,
			Reason:           fmt.Sprintf("%s is stalled with %s left; %s has 0 active lots (%d rework) and can absorb the remainder.", req.KarigarName, domain.FormatUnits(remaining, req.Unit), backup.Name, backup.ReworkCount),
			Confidence:       0.84,
			Source:           "heuristic",
			Trace:            trace,
		}, nil
	}
	return TriageProposal{
		Action:     domain.DecisionExtend,
		ExtraDays:  2,
		Reason:     fmt.Sprintf("No idle backup %s available; give %s 2 more days with daily follow-up.", req.Role, req.KarigarName),
		Confidence: 0.78,
		Source:     "heuristic",
		Trace:      trace,
	}, nil
}

const commsSystemPrompt = `You are Kedon's Comms Agent for an Indian garment factory.
Recall memories about the recipient first, then write a short, respectful, natural Hinglish WhatsApp message (1-2 sentences, no fluff).
Return ONLY JSON: {"body": "..."}`

// DraftChaseMessage uses episodic memory + optional LLM loop to craft a
// natural Hinglish follow-up instead of a robotic static template.
func (f *FactoryAgents) DraftChaseMessage(ctx context.Context, req CommsRequest) (DraftedMessage, error) {
	mems, _ := f.Store.RecallMemories(ctx, req.TenantID, req.EntityType, req.RecipientName, 4)
	if f.Runner != nil && f.Runner.APIKey != "" {
		user := fmt.Sprintf("Recipient: %s (%s). Follow-up #%d. Situation: %s",
			req.RecipientName, req.EntityType, req.ChaseNo, req.Context)
		raw, trace, err := f.Runner.Run(ctx, commsSystemPrompt, user, f.readOnlyTools(req.TenantID))
		if err == nil {
			var out struct{ Body string }
			if json.Unmarshal([]byte(raw), &out) == nil && strings.TrimSpace(out.Body) != "" {
				return DraftedMessage{Body: strings.TrimSpace(out.Body), MemoriesUsed: len(mems), Source: "llm:" + f.Runner.Model, Trace: trace}, nil
			}
		}
	}
	// Memory-aware Hinglish fallback.
	var body string
	if req.EntityType == "buyer" {
		body = fmt.Sprintf("Namaste %s ji, gentle reminder: %s. Kripya payment update share kar dijiye. Dhanyavaad!", req.RecipientName, req.Context)
	} else if req.ChaseNo <= 1 {
		body = fmt.Sprintf("%s ji, %s — kab tak maal ready ho jayega? Please ek quick update bhej dijiye.", req.RecipientName, req.Context)
	} else {
		body = fmt.Sprintf("%s ji, reminder #%d: %s. Aage ka stage ruka hua hai — aaj shaam tak kitna bhej sakte hain?", req.RecipientName, req.ChaseNo, req.Context)
	}
	return DraftedMessage{Body: body, MemoriesUsed: len(mems), Source: "heuristic"}, nil
}

func validTriageAction(a string) bool {
	return a == domain.DecisionExtend || a == domain.DecisionCloseShort || a == "reassign"
}
