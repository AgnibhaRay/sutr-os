package tools

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

// Executor runs policy evaluation and governed idempotent tool execution.
type Executor struct {
	Store    *ledger.Store
	Launcher WorkflowLauncher
	Policy   policy.Engine
	Breaker  *policy.CircuitBreaker
	Catalog  map[string]ToolDef
}

// NewExecutor creates a ready-to-use governed tool executor.
func NewExecutor(store *ledger.Store, launcher WorkflowLauncher) *Executor {
	return &Executor{
		Store:    store,
		Launcher: launcher,
		Policy:   policy.Engine{},
		Breaker:  policy.NewCircuitBreaker(3, 30*time.Second),
		Catalog:  Catalog(),
	}
}

// EvalInput is passed to Evaluate to check a tool call BEFORE executing or asking HITL.
type EvalInput struct {
	TenantID        string         `json:"tenant_id"`
	AgentName       string         `json:"agent_name"`
	SenderRole      string         `json:"sender_role"`
	TaintLevel      string         `json:"taint_level"`
	ToolName        string         `json:"tool_name"`
	Args            map[string]any `json:"args"`
	DelegationDepth int            `json:"delegation_depth"`
	Ancestors       []string       `json:"ancestors"`
}

// Evaluate hydrates live Postgres facts (tenant policy, daily usage, karigar
// role/rework, lot status, estimated PO spend, order assessment) and runs the
// deterministic Policy Engine.
func (e *Executor) Evaluate(ctx context.Context, in EvalInput) (policy.Verdict, error) {
	td, ok := e.Catalog[in.ToolName]
	if !ok {
		return policy.Verdict{
			Decision:      policy.VerdictBlockFatal,
			EffectiveTier: policy.Tier3Prohibited,
			ErrorCode:     "UNKNOWN_TOOL",
			Message:       fmt.Sprintf("Unknown tool %q is not in the governed registry.", in.ToolName),
		}, nil
	}

	p := domain.DefaultPolicy()
	var dailyTokens int
	var dailySpendPaise int64
	if e.Store != nil && in.TenantID != "" {
		if t, err := e.Store.GetTenant(ctx, in.TenantID); err == nil {
			p = t.Policy
		}
		if u, err := e.Store.GetDailyUsage(ctx, in.TenantID); err == nil {
			dailyTokens = u.TokensUsed
			dailySpendPaise = u.AutoSpendPaise
		}
	}

	preq := policy.Request{
		TenantPolicy:        p,
		AgentName:           in.AgentName,
		SenderRole:          in.SenderRole,
		TaintLevel:          in.TaintLevel,
		Tool:                td.Meta,
		Args:                in.Args,
		DailyTokensUsed:     dailyTokens,
		DailySpendUsedPaise: dailySpendPaise,
		DelegationDepth:     in.DelegationDepth,
		Ancestors:           in.Ancestors,
	}

	// Enforce per-agent delegation targets from AgentSpec.
	if in.ToolName == "delegate_to_agent" {
		target := strings.ToLower(strings.TrimSpace(strArg(in.Args, "target_agent")))
		preq.TargetAgent = target
		if spec, ok := GetSpec(in.AgentName); ok && len(spec.CanDelegateTo) > 0 && !slices.Contains(spec.CanDelegateTo, target) {
			return policy.Verdict{
				Decision:      policy.VerdictDenyReplan,
				EffectiveTier: td.Meta.DefaultTier,
				ErrorCode:     "DELEGATION_TARGET_FORBIDDEN",
				Message:       fmt.Sprintf("Agent %q cannot delegate to %q (allowed: %v).", in.AgentName, target, spec.CanDelegateTo),
				Constraints:   map[string]any{"allowed_targets": spec.CanDelegateTo},
				SuggestedFix:  "Choose an allowed specialist target or handle directly.",
			}, nil
		}
	}

	// Enrich domain-specific checks with live Postgres facts before running PDP.
	if e.Store != nil && in.TenantID != "" {
		switch in.ToolName {
		case "reassign_lot_cas", "split_lot_cas":
			lotCode := strArg(in.Args, "lot_code")
			toKarigar := strArg(in.Args, "to_karigar")
			if lotCode != "" {
				ls, err := e.Store.GetLotSnapshot(ctx, in.TenantID, lotCode)
				if errors.Is(err, ledger.ErrNotFound) {
					return policy.Verdict{
						Decision:      policy.VerdictDenyReplan,
						EffectiveTier: td.Meta.DefaultTier,
						ErrorCode:     "LOT_NOT_FOUND",
						Message:       fmt.Sprintf("Lot %q does not exist.", lotCode),
						SuggestedFix:  "Call list_open_lots to inspect valid lot codes.",
					}, nil
				}
				if err == nil {
					preq.TargetLotStatus = ls.Status
					for _, st := range p.Stages {
						if strings.EqualFold(st.Name, ls.Stage) {
							preq.StageRequiredRole = st.Role
							break
						}
					}
				}
			}
			if toKarigar != "" {
				cand, role, err := e.Store.FindKarigarByName(ctx, in.TenantID, toKarigar)
				if errors.Is(err, ledger.ErrNotFound) {
					return policy.Verdict{
						Decision:      policy.VerdictDenyReplan,
						EffectiveTier: td.Meta.DefaultTier,
						ErrorCode:     "KARIGAR_NOT_FOUND",
						Message:       fmt.Sprintf("No karigar matching %q found in this factory.", toKarigar),
						SuggestedFix:  fmt.Sprintf("Call list_karigars(role=%q) and pick an existing karigar.", preq.StageRequiredRole),
					}, nil
				}
				if err == nil {
					preq.TargetKarigarRole = role
					preq.TargetKarigarName = cand.Name
					if cand.CompletedLots > 0 {
						preq.ReworkPct = (float64(cand.ReworkCount) / float64(cand.CompletedLots)) * 100
					}
				}
			}

		case "raise_purchase_order":
			meters := floatArg(in.Args, "meters")
			preq.EstimatedSpend = int64(math.Round(meters * float64(p.FabricCostPaisePerMeter)))

		case "create_and_start_order":
			qty := int(floatArg(in.Args, "quantity"))
			pricePaise := int64(math.Round(floatArg(in.Args, "unit_price_rupees") * 100))
			dueDays := int(floatArg(in.Args, "due_in_days"))
			if qty > 0 && pricePaise > 0 && dueDays > 0 {
				now := time.Now()
				as := domain.AssessOrder(p, qty, pricePaise, now, now.Add(p.Days(dueDays)))
				preq.OrderAssessment = &as
			}

		case "propose_vendor_payout":
			preq.EstimatedSpend = int64(math.Round(floatArg(in.Args, "amount_rupees") * 100))
			if lotCode := strArg(in.Args, "lot_code"); lotCode != "" {
				if ls, err := e.Store.GetLotSnapshot(ctx, in.TenantID, lotCode); err == nil {
					preq.TargetLotStatus = ls.Status
				}
			}
		}
	}

	return e.Policy.Evaluate(preq), nil
}

// ExecInput invokes one policy-approved tool with deterministic idempotency.
type ExecInput struct {
	TenantID       string         `json:"tenant_id"`
	WorkflowID     string         `json:"workflow_id"`
	ThreadID       string         `json:"thread_id"`
	AgentName      string         `json:"agent_name"`
	TurnNo         int            `json:"turn_no"`
	ToolCallID     string         `json:"tool_call_id"`
	ToolName       string         `json:"tool_name"`
	RiskTier       string         `json:"risk_tier"`
	PolicyVerdict  string         `json:"policy_verdict"`
	IdempotencyKey string         `json:"idempotency_key"`
	TaintLevel     string         `json:"taint_level,omitempty"`
	Args           map[string]any `json:"args"`
	EscalationID   string         `json:"escalation_id,omitempty"`
}

// ExecOutput is serialized back into the LLM's tool observation message.
type ExecOutput struct {
	Status        string `json:"status"` // EXECUTED | REPLAYED | CONFLICT_STALE_STATE | CIRCUIT_OPEN | ERROR
	Result        any    `json:"result,omitempty"`
	Error         string `json:"error,omitempty"`
	SummaryStub   string `json:"summary_stub"`
	WriteMutated  bool   `json:"write_mutated"`
	SpendPaise    int64  `json:"spend_paise,omitempty"`
	TaintElevated bool   `json:"taint_elevated,omitempty"` // true when read touched UNTRUSTED_EXTERNAL data
}

// Execute claims the idempotency slot in tool_executions, checks the per-tool
// circuit breaker, executes the tool, and records the receipt.
func (e *Executor) Execute(ctx context.Context, in ExecInput) (ExecOutput, error) {
	if allowed, st := e.Breaker.Allow(in.ToolName); !allowed {
		return ExecOutput{
			Status:      "CIRCUIT_OPEN",
			Error:       fmt.Sprintf("Tool %q circuit breaker is %s due to repeated upstream failures; try an alternative or escalate.", in.ToolName, st),
			SummaryStub: fmt.Sprintf("[tool %s circuit OPEN]", in.ToolName),
		}, nil
	}

	td, ok := e.Catalog[in.ToolName]
	if !ok {
		return ExecOutput{Status: "ERROR", Error: "unknown tool", SummaryStub: "[unknown tool]"}, nil
	}

	argsHash := policy.CanonicalArgsHash(in.ToolName, in.Args)
	argsRaw, _ := json.Marshal(in.Args)
	idemKey := in.IdempotencyKey
	if idemKey == "" {
		idemKey = policy.DeterministicIdemKey(in.WorkflowID, in.TurnNo, in.ToolCallID)
	}

	// Claim idempotency receipt in Postgres BEFORE executing mutating writes.
	if e.Store != nil && td.Meta.Mutating {
		var escPtr *string
		if in.EscalationID != "" {
			escPtr = &in.EscalationID
		}
		existing, alreadyDone, err := e.Store.ClaimToolExecution(ctx, ledger.ToolExecution{
			TenantID:       in.TenantID,
			WorkflowID:     in.WorkflowID,
			AgentName:      in.AgentName,
			TurnNo:         in.TurnNo,
			ToolCallID:     in.ToolCallID,
			ToolName:       in.ToolName,
			RiskTier:       in.RiskTier,
			IdempotencyKey: idemKey,
			ArgsHash:       argsHash,
			ArgsJSON:       argsRaw,
			PolicyVerdict:  in.PolicyVerdict,
			Status:         "PENDING",
			EscalationID:   escPtr,
		})
		if err != nil {
			return ExecOutput{}, err
		}
		if alreadyDone {
			var cached any
			_ = json.Unmarshal(existing.ResultJSON, &cached)
			return ExecOutput{
				Status:      "REPLAYED",
				Result:      cached,
				SummaryStub: fmt.Sprintf("[replayed %s status=%s]", in.ToolName, existing.Status),
			}, nil
		}
	}

	res, spendPaise, taintElevated, err := e.dispatch(ctx, in, idemKey)
	if err != nil {
		// Optimistic concurrency conflict is NOT a crash — feed fresh state back to LLM for semantic replanning!
		var conflict *ledger.ErrVersionConflict
		if errors.As(err, &conflict) {
			payload := map[string]any{
				"error_code":       "CONFLICT_STALE_STATE",
				"message":          conflict.Error(),
				"expected_version": conflict.ExpectedVersion,
				"actual_version":   conflict.ActualVersion,
				"fresh_snapshot":   conflict.FreshSnapshot,
				"suggested_fix":    "Inspect fresh_snapshot above and re-evaluate whether your write is still needed using actual_version.",
			}
			if e.Store != nil && td.Meta.Mutating {
				_ = e.Store.CompleteToolExecution(ctx, in.TenantID, idemKey, "CONFLICT", payload, in.EscalationID)
			}
			return ExecOutput{
				Status:      "CONFLICT_STALE_STATE",
				Result:      payload,
				Error:       conflict.Error(),
				SummaryStub: fmt.Sprintf("[CAS conflict on %s: expected v%d, actual v%d]", in.ToolName, conflict.ExpectedVersion, conflict.ActualVersion),
			}, nil
		}

		e.Breaker.RecordFailure(in.ToolName)
		if e.Store != nil && td.Meta.Mutating {
			_ = e.Store.CompleteToolExecution(ctx, in.TenantID, idemKey, "FAILED", map[string]string{"error": err.Error()}, in.EscalationID)
		}
		return ExecOutput{
			Status:      "ERROR",
			Error:       err.Error(),
			SummaryStub: fmt.Sprintf("[tool %s failed: %s]", in.ToolName, err.Error()),
		}, nil
	}

	e.Breaker.RecordSuccess(in.ToolName)
	if e.Store != nil && td.Meta.Mutating {
		_ = e.Store.CompleteToolExecution(ctx, in.TenantID, idemKey, "EXECUTED", res, in.EscalationID)
		_, _ = e.Store.RecordDailyUsage(ctx, in.TenantID, 0, 0, 1, spendPaise)
	}
	return ExecOutput{
		Status:        "EXECUTED",
		Result:        res,
		SummaryStub:   fmt.Sprintf("[tool %s EXECUTED at turn %d]", in.ToolName, in.TurnNo),
		WriteMutated:  td.Meta.Mutating,
		SpendPaise:    spendPaise,
		TaintElevated: taintElevated,
	}, nil
}

func (e *Executor) dispatch(ctx context.Context, in ExecInput, idemKey string) (any, int64, bool, error) {
	if e.Store == nil {
		return nil, 0, false, errors.New("ledger store not configured")
	}
	switch in.ToolName {
	case "get_factory_snapshot":
		snap, err := e.Store.FactorySnapshot(ctx, in.TenantID)
		return snap, 0, false, err

	case "list_open_lots":
		limit := int(floatArg(in.Args, "limit"))
		lots, err := e.Store.ListOpenLotsWithVersion(ctx, in.TenantID, limit)
		return lots, 0, false, err

	case "get_lot":
		ls, err := e.Store.GetLotSnapshot(ctx, in.TenantID, strArg(in.Args, "lot_code"))
		return ls, 0, false, err

	case "list_karigars":
		role := strArg(in.Args, "role")
		cands, err := e.Store.ListCandidates(ctx, in.TenantID, role)
		if err != nil {
			return nil, 0, false, err
		}
		type enriched struct {
			domain.KarigarCandidate
			Role      string  `json:"role"`
			ReworkPct float64 `json:"rework_pct"`
		}
		out := make([]enriched, 0, len(cands))
		for _, c := range cands {
			pct := 0.0
			if c.CompletedLots > 0 {
				pct = math.Round((float64(c.ReworkCount)/float64(c.CompletedLots))*1000) / 10
			}
			out = append(out, enriched{KarigarCandidate: c, Role: role, ReworkPct: pct})
		}
		return out, 0, false, nil

	case "get_fabric_stock":
		stock, err := e.Store.ListStock(ctx, in.TenantID)
		return stock, 0, false, err

	case "list_purchase_orders":
		pos, err := e.Store.ListPurchaseOrders(ctx, in.TenantID, 15)
		return pos, 0, false, err

	case "read_shared_context":
		var scopes []string
		if raw, ok := in.Args["scopes"].([]any); ok {
			for _, x := range raw {
				if s, ok := x.(string); ok && s != "" {
					scopes = append(scopes, s)
				}
			}
		}
		entries, err := e.Store.ReadSharedContext(ctx, in.TenantID, scopes, 20)
		elevated := false
		for _, ent := range entries {
			if ent.TaintLevel == policy.TaintUntrustedExternal {
				elevated = true
				break
			}
		}
		return entries, 0, elevated, err

	case "read_agent_messages":
		msgs, err := e.Store.ListAgentMessages(ctx, in.TenantID, strArg(in.Args, "thread_id"), 20)
		return msgs, 0, false, err

	case "recall_memories":
		mems, err := e.Store.RecallMemories(ctx, in.TenantID, strArg(in.Args, "entity_type"), strArg(in.Args, "entity_id"), 8)
		elevated := false
		for _, m := range mems {
			if m.TaintLevel == policy.TaintUntrustedExternal {
				elevated = true
				break
			}
		}
		return mems, 0, elevated, err

	case "simulate_order_assessment":
		t, err := e.Store.GetTenant(ctx, in.TenantID)
		if err != nil {
			return nil, 0, false, err
		}
		qty := int(floatArg(in.Args, "quantity"))
		pricePaise := int64(math.Round(floatArg(in.Args, "unit_price_rupees") * 100))
		dueDays := int(floatArg(in.Args, "due_in_days"))
		now := time.Now()
		return domain.AssessOrder(t.Policy, qty, pricePaise, now, now.Add(t.Policy.Days(dueDays))), 0, false, nil

	case "reassign_lot_cas":
		lotCode := strArg(in.Args, "lot_code")
		toKarigar := strArg(in.Args, "to_karigar")
		expVer := int(floatArg(in.Args, "expected_version"))
		reason := strArg(in.Args, "reason")
		cand, _, err := e.Store.FindKarigarByName(ctx, in.TenantID, toKarigar)
		if err != nil {
			return nil, 0, false, err
		}
		updated, err := e.Store.ReassignLotCAS(ctx, in.TenantID, lotCode, expVer, cand.ID, cand.Name, cand.Phone, reason, idemKey)
		if err != nil {
			return nil, 0, false, err
		}
		if e.Launcher != nil && updated.WorkflowID != "" {
			_ = e.Launcher.SignalReassignLot(ctx, updated.WorkflowID, domain.ReassignLotRequest{
				IdempotencyKey: idemKey, ToKarigarID: cand.ID, ToKarigarName: cand.Name,
				ToKarigarPhone: cand.Phone, Reason: reason,
			})
		}
		return updated, 0, false, nil

	case "split_lot_cas":
		lotCode := strArg(in.Args, "lot_code")
		moveUnits := floatArg(in.Args, "move_units")
		toKarigar := strArg(in.Args, "to_karigar")
		expVer := int(floatArg(in.Args, "expected_version"))
		reason := strArg(in.Args, "reason")
		cand, _, err := e.Store.FindKarigarByName(ctx, in.TenantID, toKarigar)
		if err != nil {
			return nil, 0, false, err
		}
		splitRes, err := e.Store.SplitLotCAS(ctx, in.TenantID, lotCode, expVer, moveUnits, cand.ID, cand.Name, cand.Phone, reason, idemKey)
		if err != nil {
			return nil, 0, false, err
		}
		if e.Launcher != nil {
			// DDQ Finding #3: signal the running parent LotWorkflow FIRST so it reduces
			// its issued target AND spawns/awaits the child LotWorkflow inside the
			// parent order's stage tree (zero stall!). Fall back to direct start only
			// if the parent workflow doesn't exist (e.g., seeded standalone lot).
			signaled := false
			if splitRes.OriginalWorkflowID != "" {
				if serr := e.Launcher.SignalSplitLot(ctx, splitRes.OriginalWorkflowID, domain.SplitLotNotice{
					IdempotencyKey: idemKey,
					MoveUnits:      moveUnits,
					NewIssued:      splitRes.OriginalNewIssued,
					NewPiecesIn:    splitRes.OriginalPiecesIn,
					ChildLot:       splitRes.NewLot,
					Reason:         reason,
				}); serr == nil {
					signaled = true
				}
			}
			if !signaled {
				if t, terr := e.Store.GetTenant(ctx, in.TenantID); terr == nil {
					if ord, oerr := e.Store.GetOrder(ctx, in.TenantID, splitRes.OrderID); oerr == nil {
						for _, st := range t.Policy.Stages {
							if strings.EqualFold(st.Name, splitRes.Stage) {
								_ = e.Launcher.StartLotWorkflow(ctx, SplitLotLaunchRequest{
									TenantID: in.TenantID, Order: ord, Stage: st, Lot: splitRes.NewLot, Policy: t.Policy,
								})
								break
							}
						}
					}
				}
			}
		}
		return splitRes, 0, false, nil

	case "raise_purchase_order":
		t, err := e.Store.GetTenant(ctx, in.TenantID)
		if err != nil {
			return nil, 0, false, err
		}
		sku := strArg(in.Args, "sku")
		meters := floatArg(in.Args, "meters")
		supplier := strArg(in.Args, "supplier_name")
		if supplier == "" {
			supplier = "Surat Textile Mills"
		}
		costPaise := int64(math.Round(meters * float64(t.Policy.FabricCostPaisePerMeter)))
		poKey := "agent-po:" + idemKey
		if e.Launcher != nil {
			if err := e.Launcher.StartPurchaseWorkflow(ctx, PurchaseLaunchRequest{
				TenantID: in.TenantID, SKU: sku, SupplierName: supplier, Meters: meters,
				TriggeredBy: in.AgentName, ThreadID: in.ThreadID, IdempotencyKey: poKey,
				PreApproved: in.EscalationID != "", Policy: t.Policy,
			}); err != nil {
				return nil, 0, false, err
			}
			return map[string]any{
				"status": "PO_WORKFLOW_STARTED", "sku": sku, "meters": meters,
				"supplier": supplier, "estimated_cost": domain.Rupees(costPaise), "idempotency_key": poKey,
			}, costPaise, false, nil
		}
		po, err := e.Store.CreatePurchaseOrder(ctx, ledger.NewPurchaseOrder{
			TenantID: in.TenantID, SKU: sku, SupplierName: supplier, Meters: meters,
			CostPaise: costPaise, TriggeredBy: in.AgentName, IdempotencyKey: poKey,
		})
		return po, costPaise, false, err

	case "create_and_start_order":
		t, err := e.Store.GetTenant(ctx, in.TenantID)
		if err != nil {
			return nil, 0, false, err
		}
		qty := int(floatArg(in.Args, "quantity"))
		pricePaise := int64(math.Round(floatArg(in.Args, "unit_price_rupees") * 100))
		dueDays := int(floatArg(in.Args, "due_in_days"))
		o, err := e.Store.CreateOrder(ctx, ledger.NewOrder{
			TenantID: in.TenantID, BuyerName: strArg(in.Args, "buyer_name"), BuyerPhone: strArg(in.Args, "buyer_phone"),
			ItemName: strArg(in.Args, "item_name"), FabricSKU: strArg(in.Args, "fabric_sku"),
			Quantity: qty, UnitPricePaise: pricePaise, DueDate: time.Now().Add(t.Policy.Days(dueDays)),
			IdempotencyKey: "agent-order:" + idemKey,
		})
		if err != nil {
			return nil, 0, false, err
		}
		if e.Launcher != nil {
			if err := e.Launcher.StartOrderWorkflow(ctx, domain.OrderInput{
				TenantID: t.ID, OrderID: o.ID, OrderCode: o.Code, BuyerName: o.BuyerName, BuyerPhone: o.BuyerPhone,
				ItemName: o.ItemName, FabricSKU: o.FabricSKU, Quantity: o.Quantity, UnitPricePaise: o.UnitPricePaise,
				DueDate: o.DueDate, Policy: t.Policy,
			}); err != nil {
				return nil, 0, false, err
			}
		}
		return o, 0, false, nil

	case "send_whatsapp_message":
		name, phone, kind, err := e.Store.ResolveRecipientPhone(ctx, in.TenantID, strArg(in.Args, "recipient_name"))
		if err != nil {
			return nil, 0, false, fmt.Errorf("verified recipient %q not found in tenant contacts", strArg(in.Args, "recipient_name"))
		}
		var orderID string
		if oc := strArg(in.Args, "order_code"); oc != "" {
			if o, oerr := e.Store.GetOrderByCode(ctx, in.TenantID, oc); oerr == nil {
				orderID = o.ID
			}
		}
		body := strArg(in.Args, "body")
		if err := e.Store.SendWhatsAppOutbox(ctx, in.TenantID, orderID, in.AgentName, name, phone, body, idemKey); err != nil {
			return nil, 0, false, err
		}
		return map[string]any{"sent_to": name, "phone": phone, "recipient_kind": kind, "body": body}, 0, false, nil

	case "publish_shared_context_cas":
		expVer := -1
		if _, ok := in.Args["expected_version"]; ok {
			expVer = int(floatArg(in.Args, "expected_version"))
		}
		newVer, err := e.Store.PublishContextCAS(ctx, ledger.UpsertContextInput{
			TenantID: in.TenantID, Scope: strArg(in.Args, "scope"), Key: strArg(in.Args, "key"),
			AuthorAgent: in.AgentName, Severity: strArg(in.Args, "severity"), Summary: strArg(in.Args, "summary"),
			TaintLevel: in.TaintLevel,
		}, expVer)
		if err != nil {
			return nil, 0, false, err
		}
		return map[string]any{"scope": strArg(in.Args, "scope"), "key": strArg(in.Args, "key"), "version": newVer, "taint_level": in.TaintLevel}, 0, false, nil

	case "post_agent_message":
		err := e.Store.PostAgentMessage(ctx, ledger.NewAgentMessage{
			TenantID: in.TenantID, ThreadID: in.ThreadID, FromAgent: in.AgentName,
			ToAgent: strArg(in.Args, "to_agent"), Topic: strArg(in.Args, "topic"),
			Body: strArg(in.Args, "body"), DedupeKey: "agent-bus:" + idemKey,
		})
		return map[string]any{"posted": true, "to_agent": strArg(in.Args, "to_agent")}, 0, false, err

	case "remember_fact":
		fact := strArg(in.Args, "fact")
		h := sha1.Sum([]byte(strings.ToLower(strings.TrimSpace(fact))))
		err := e.Store.Remember(ctx, ledger.NewMemory{
			TenantID: in.TenantID, EntityType: strArg(in.Args, "entity_type"),
			EntityID: strArg(in.Args, "entity_id"), EntityName: strArg(in.Args, "entity_id"),
			Fact: fact, FactHash: hex.EncodeToString(h[:8]), Confidence: 0.90, TaintLevel: in.TaintLevel,
		})
		return map[string]any{"remembered": true, "taint_level": in.TaintLevel}, 0, false, err

	case "propose_vendor_payout":
		t, err := e.Store.GetTenant(ctx, in.TenantID)
		if err != nil {
			return nil, 0, false, err
		}
		ls, err := e.Store.GetLotSnapshot(ctx, in.TenantID, strArg(in.Args, "lot_code"))
		if err != nil {
			return nil, 0, false, err
		}
		paise := int64(math.Round(floatArg(in.Args, "amount_rupees") * 100))
		if e.Launcher == nil {
			return nil, 0, false, errors.New("workflow launcher unavailable for payment workflow")
		}
		if err := e.Launcher.StartPaymentWorkflow(ctx, PaymentLaunchRequest{
			TenantID: in.TenantID, OrderID: ls.OrderID, LotID: ls.LotID, LotCode: ls.LotCode,
			KarigarID: ls.KarigarID, KarigarName: ls.KarigarName, KarigarPhone: ls.KarigarPhone,
			Stage: ls.Stage, AmountPaise: paise, IdempotencyKey: "agent-pay:" + idemKey,
			Source: "vendor_bill", Policy: t.Policy,
		}); err != nil {
			return nil, 0, false, err
		}
		return map[string]any{"payment_workflow_started": true, "lot_code": ls.LotCode, "amount": domain.Rupees(paise)}, paise, false, nil

	case "cancel_order":
		o, err := e.Store.GetOrderByCode(ctx, in.TenantID, strArg(in.Args, "order_code"))
		if err != nil {
			return nil, 0, false, err
		}
		if e.Launcher != nil {
			if err := e.Launcher.SignalCancelOrder(ctx, o.WorkflowID, strArg(in.Args, "reason")); err != nil {
				return nil, 0, false, err
			}
		}
		return map[string]any{"cancelling": true, "order_code": o.Code}, 0, false, nil
	}
	return nil, 0, false, fmt.Errorf("unhandled tool %q", in.ToolName)
}

func strArg(m map[string]any, k string) string {
	v, _ := m[k].(string)
	return strings.TrimSpace(v)
}

func floatArg(m map[string]any, k string) float64 {
	switch x := m[k].(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case int64:
		return float64(x)
	default:
		return 0
	}
}
