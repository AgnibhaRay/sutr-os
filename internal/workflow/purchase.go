package workflow

import (
	"fmt"
	"math"

	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// PurchaseInput starts the autonomous Purchase Agent for one fabric replenishment PO.
type PurchaseInput struct {
	TenantID       string        `json:"tenant_id"`
	SKU            string        `json:"sku"`
	SupplierName   string        `json:"supplier_name"`
	Meters         float64       `json:"meters"`
	TriggeredBy    string        `json:"triggered_by"` // manager | fabric | owner
	ThreadID       string        `json:"thread_id"`
	IdempotencyKey string        `json:"idempotency_key"`
	PreApproved    bool          `json:"pre_approved,omitempty"` // true when AgentLoop Tier-2 HITL already approved
	Policy         domain.Policy `json:"policy"`
}

// PurchaseResult is the Purchase Agent's final procurement receipt.
type PurchaseResult struct {
	POCode    string  `json:"po_code"`
	Status    string  `json:"status"`
	Meters    float64 `json:"meters"`
	CostPaise int64   `json:"cost_paise"`
}

// PurchaseState is queryable live while a PO is awaiting approval or in transit.
type PurchaseState struct {
	POCode       string  `json:"po_code,omitempty"`
	SKU          string  `json:"sku"`
	SupplierName string  `json:"supplier_name"`
	Meters       float64 `json:"meters"`
	CostPaise    int64   `json:"cost_paise"`
	Status       string  `json:"status"`
	WaitingOn    string  `json:"waiting_on,omitempty"`
	timeline
}

// PurchaseWorkflow is the Purchase Agent: it raises a fabric PO autonomously
// up to 2x AutoPayLimitPaise (or escalates to the owner if larger), waits
// durably for supplier delivery (SignalPOReceived or transit timer), restocks
// the warehouse ledger idempotently, and broadcasts completion on the agent bus.
func PurchaseWorkflow(ctx workflow.Context, in PurchaseInput) (PurchaseResult, error) {
	ctx = withTenantPriority(withActivityDefaults(ctx), in.TenantID, 3)
	if in.Policy.FabricCostPaisePerMeter <= 0 && in.Policy.AutoPayLimitPaise <= 0 && len(in.Policy.Stages) == 0 {
		in.Policy = domain.DefaultPolicy()
	}
	if in.Meters <= 0 {
		in.Meters = 400
	}
	if in.SupplierName == "" {
		in.SupplierName = "Surat Textile Mills"
	}
	if in.TriggeredBy == "" {
		in.TriggeredBy = domain.AgentSupervisor
	}
	if in.IdempotencyKey == "" {
		in.IdempotencyKey = workflow.GetInfo(ctx).WorkflowExecution.ID
	}
	threadID := in.ThreadID
	if threadID == "" {
		threadID = "po:" + in.SKU + ":" + in.IdempotencyKey
	}

	costPaise := int64(math.Round(in.Meters * float64(in.Policy.FabricCostPaisePerMeter)))
	needsApproval := !in.PreApproved && costPaise > in.Policy.AutoPayLimitPaise*2

	st := &PurchaseState{
		SKU:          in.SKU,
		SupplierName: in.SupplierName,
		Meters:       in.Meters,
		CostPaise:    costPaise,
		Status:       "ORDERED",
	}
	if needsApproval {
		st.Status = "NEEDS_APPROVAL"
	}
	if err := workflow.SetQueryHandler(ctx, QueryState, func() (*PurchaseState, error) { return st, nil }); err != nil {
		return PurchaseResult{}, err
	}

	var po ledger.PurchaseOrder
	if err := workflow.ExecuteActivity(ctx, acts.CreatePurchaseOrder, activities.CreatePOInput{
		TenantID:       in.TenantID,
		SKU:            in.SKU,
		SupplierName:   in.SupplierName,
		Meters:         in.Meters,
		CostPaise:      costPaise,
		NeedsApproval:  needsApproval,
		TriggeredBy:    in.TriggeredBy,
		WorkflowID:     workflow.GetInfo(ctx).WorkflowExecution.ID,
		IdempotencyKey: in.IdempotencyKey,
	}).Get(ctx, &po); err != nil {
		return PurchaseResult{}, err
	}

	poID := po.ID
	if poID == "" {
		poID = in.IdempotencyKey
	}
	poCode := po.POCode
	if poCode == "" {
		poCode = "PO-" + poID
	}
	supplier := po.SupplierName
	if supplier == "" {
		supplier = in.SupplierName
	}
	st.POCode = poCode
	st.SupplierName = supplier
	if po.Status != "" {
		st.Status = po.Status
	}

	activeSummary := fmt.Sprintf("%s ordered: %.0f m of %s from %s (%s)", poCode, in.Meters, in.SKU, supplier, domain.Rupees(costPaise))
	if needsApproval {
		activeSummary = fmt.Sprintf("%s awaiting owner approval: %.0f m of %s from %s (%s)", poCode, in.Meters, in.SKU, supplier, domain.Rupees(costPaise))
	}
	st.add(ctx, domain.AgentPurchase, "%s", activeSummary)

	publishContext(ctx, activities.PublishContextInput{
		TenantID:    in.TenantID,
		Scope:       "sku:" + in.SKU,
		Key:         "po_active",
		AuthorAgent: domain.AgentPurchase,
		Severity:    "INFO",
		Summary:     activeSummary,
		Data: map[string]any{
			"po_id": poID, "po_code": poCode, "sku": in.SKU,
			"supplier_name": supplier, "meters": in.Meters,
			"cost_paise": costPaise, "status": st.Status,
		},
	})
	postAgentMsg(ctx, activities.AgentMessageInput{
		TenantID:  in.TenantID,
		ThreadID:  threadID,
		FromAgent: domain.AgentPurchase,
		ToAgent:   domain.AgentSupervisor,
		Topic:     "po_created",
		Body:      activeSummary,
		Payload:   map[string]any{"po_code": poCode, "sku": in.SKU, "meters": in.Meters, "cost_paise": costPaise, "needs_approval": needsApproval},
		DedupeKey: "msg:po-created:mgr:" + poID,
	})
	postAgentMsg(ctx, activities.AgentMessageInput{
		TenantID:  in.TenantID,
		ThreadID:  threadID,
		FromAgent: domain.AgentPurchase,
		ToAgent:   domain.AgentFabric,
		Topic:     "po_created",
		Body:      activeSummary,
		Payload:   map[string]any{"po_code": poCode, "sku": in.SKU, "meters": in.Meters, "cost_paise": costPaise, "needs_approval": needsApproval},
		DedupeKey: "msg:po-created:fab:" + poID,
	})

	if needsApproval {
		d, err := askOwner(ctx, in.Policy, activities.EscalateInput{
			TenantID: in.TenantID,
			Agent:    domain.AgentPurchase,
			Kind:     "po_approval",
			Question: fmt.Sprintf("Approve %s for %.0f m of %s from %s (%s, above %s auto-PO limit)?",
				poCode, in.Meters, in.SKU, supplier, domain.Rupees(costPaise), domain.Rupees(in.Policy.AutoPayLimitPaise*2)),
			Options:   []string{domain.DecisionApprove, domain.DecisionReject},
			Context:   po,
			DedupeKey: "po-approval:" + poID,
		}, &st.WaitingOn)
		if err != nil {
			return PurchaseResult{}, err
		}
		if d.Decision != domain.DecisionApprove {
			cancelMsg := fmt.Sprintf("Owner rejected %s (%.0f m of %s, %s). PO cancelled.", poCode, in.Meters, in.SKU, domain.Rupees(costPaise))
			if err := workflow.ExecuteActivity(ctx, acts.UpdatePOStatus, activities.UpdatePOStatusInput{
				TenantID:  in.TenantID,
				POID:      poID,
				POCode:    poCode,
				Status:    "CANCELLED",
				Message:   cancelMsg,
				DedupeKey: "po-cancel:" + poID,
			}).Get(ctx, nil); err != nil {
				return PurchaseResult{}, err
			}
			st.Status = "CANCELLED"
			st.add(ctx, domain.AgentPurchase, "%s", cancelMsg)
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    in.TenantID,
				Scope:       "sku:" + in.SKU,
				Key:         "po_active",
				AuthorAgent: domain.AgentPurchase,
				Severity:    "WARN",
				Summary:     fmt.Sprintf("%s cancelled by owner (%.0f m of %s not ordered)", poCode, in.Meters, in.SKU),
				Data:        map[string]any{"po_id": poID, "po_code": poCode, "sku": in.SKU, "status": "CANCELLED"},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  in.TenantID,
				ThreadID:  threadID,
				FromAgent: domain.AgentPurchase,
				ToAgent:   domain.AgentSupervisor,
				Topic:     "po_cancelled",
				Body:      cancelMsg,
				Payload:   map[string]any{"po_code": poCode, "sku": in.SKU, "status": "CANCELLED"},
				DedupeKey: "msg:po-cancelled:mgr:" + poID,
			})
			return PurchaseResult{POCode: poCode, Status: "CANCELLED", Meters: in.Meters, CostPaise: costPaise}, nil
		}

		orderMsg := fmt.Sprintf("Owner approved %s. Dispatched PO for %.0f m of %s to %s.", poCode, in.Meters, in.SKU, supplier)
		if err := workflow.ExecuteActivity(ctx, acts.UpdatePOStatus, activities.UpdatePOStatusInput{
			TenantID:     in.TenantID,
			POID:         poID,
			POCode:       poCode,
			Status:       "ORDERED",
			Message:      orderMsg,
			DedupeKey:    "po-ordered:" + poID,
			SupplierName: supplier,
			SKU:          in.SKU,
			Meters:       in.Meters,
			CostPaise:    costPaise,
		}).Get(ctx, nil); err != nil {
			return PurchaseResult{}, err
		}
		st.Status = "ORDERED"
		st.add(ctx, domain.AgentPurchase, "%s", orderMsg)
	}

	// Wait durably for supplier delivery: either early receipt signal or transit timer.
	receivedCh := workflow.GetSignalChannel(ctx, SignalPOReceived)
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(receivedCh, func(c workflow.ReceiveChannel, _ bool) {
		var payload any
		c.Receive(ctx, &payload)
	})
	sel.AddFuture(workflow.NewTimer(timerCtx, in.Policy.Day()), func(workflow.Future) {})
	sel.Select(ctx)
	cancelTimer()
	if ctx.Err() != nil {
		return PurchaseResult{}, ctx.Err()
	}

	var availAfter float64
	if err := workflow.ExecuteActivity(ctx, acts.RestockFabric, activities.StockInput{
		TenantID:       in.TenantID,
		SKU:            in.SKU,
		Meters:         in.Meters,
		IdempotencyKey: "po-restock:" + poID,
	}).Get(ctx, &availAfter); err != nil {
		return PurchaseResult{}, err
	}

	receivedSummary := fmt.Sprintf("%s received (+%.0fm); warehouse restocked", poCode, in.Meters)
	if err := workflow.ExecuteActivity(ctx, acts.UpdatePOStatus, activities.UpdatePOStatusInput{
		TenantID:  in.TenantID,
		POID:      poID,
		POCode:    poCode,
		Status:    "RECEIVED",
		Message:   fmt.Sprintf("%s (%.0f m of %s available).", receivedSummary, availAfter, in.SKU),
		DedupeKey: "po-received:" + poID,
	}).Get(ctx, nil); err != nil {
		return PurchaseResult{}, err
	}
	st.Status = "RECEIVED"
	st.add(ctx, domain.AgentPurchase, "%s", receivedSummary)

	publishContext(ctx, activities.PublishContextInput{
		TenantID:    in.TenantID,
		Scope:       "sku:" + in.SKU,
		Key:         "po_active",
		AuthorAgent: domain.AgentPurchase,
		Severity:    "INFO",
		Summary:     receivedSummary,
		Data: map[string]any{
			"po_id": poID, "po_code": poCode, "sku": in.SKU,
			"meters": in.Meters, "available_after": availAfter, "status": "RECEIVED",
		},
	})
	postAgentMsg(ctx, activities.AgentMessageInput{
		TenantID:  in.TenantID,
		ThreadID:  threadID,
		FromAgent: domain.AgentPurchase,
		ToAgent:   domain.AgentFabric,
		Topic:     "po_received",
		Body:      fmt.Sprintf("%s — warehouse now at %.0f m of %s.", receivedSummary, availAfter, in.SKU),
		Payload:   map[string]any{"po_code": poCode, "sku": in.SKU, "meters": in.Meters, "available_after": availAfter},
		DedupeKey: "msg:po-received:fab:" + poID,
	})
	postAgentMsg(ctx, activities.AgentMessageInput{
		TenantID:  in.TenantID,
		ThreadID:  threadID,
		FromAgent: domain.AgentPurchase,
		ToAgent:   domain.AgentSupervisor,
		Topic:     "po_received",
		Body:      fmt.Sprintf("%s — warehouse now at %.0f m of %s.", receivedSummary, availAfter, in.SKU),
		Payload:   map[string]any{"po_code": poCode, "sku": in.SKU, "meters": in.Meters, "available_after": availAfter},
		DedupeKey: "msg:po-received:mgr:" + poID,
	})

	return PurchaseResult{
		POCode:    poCode,
		Status:    "RECEIVED",
		Meters:    in.Meters,
		CostPaise: costPaise,
	}, nil
}
