// Package manager implements Kedon's Company Manager Orchestrator.
//
// Unlike read-only Q&A chatbots, the Company Manager can coordinate the entire
// factory end-to-end across Sales, Fabric, Purchase, People, Work-Orders,
// Finance, Dispatch, and Accounts:
//   - Shares live state through the Postgres Shared Context Blackboard
//   - Communicates explicitly via the append-only Inter-Agent Message Bus
//   - Delegates durable execution to Temporal workflows (OrderWorkflow,
//     PurchaseWorkflow, LotWorkflow reassignment, FactorySupervisorWorkflow)
//   - Enforces Layer 0 sender-role RBAC and deterministic domain math
package manager

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/errgroup"

	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/harness"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/workflow"
)

// Management directive kinds.
const (
	DirectiveCreateOrder  = "CREATE_ORDER"
	DirectiveProcureStock = "PROCURE_STOCK"
	DirectiveReassignLot  = "REASSIGN_LOT"
	DirectiveCompanyBrief = "COMPANY_BRIEF"
	DirectiveQuery        = "QUERY"
)

// Dispatcher abstracts Temporal workflow dispatch so the Company Manager is
// cleanly testable in isolation and strongly typed in production.
type Dispatcher interface {
	StartOrder(ctx context.Context, workflowID string, in domain.OrderInput) error
	StartPurchase(ctx context.Context, workflowID string, in workflow.PurchaseInput) error
	SignalReassignLot(ctx context.Context, workflowID string, req domain.ReassignLotRequest) error
	TriggerSupervisor(ctx context.Context, tenantID string, ev workflow.SupervisorEvent) error
}

// TemporalDispatcher executes real durable workflows on Temporal.
type TemporalDispatcher struct {
	Client    client.Client
	TaskQueue string
}

func (d *TemporalDispatcher) queue() string {
	if d.TaskQueue != "" {
		return d.TaskQueue
	}
	return workflow.TaskQueue
}

func (d *TemporalDispatcher) StartOrder(ctx context.Context, workflowID string, in domain.OrderInput) error {
	_, err := d.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    workflowID,
		TaskQueue:             d.queue(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, workflow.OrderWorkflow, in)
	return err
}

func (d *TemporalDispatcher) StartPurchase(ctx context.Context, workflowID string, in workflow.PurchaseInput) error {
	_, err := d.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    workflowID,
		TaskQueue:             d.queue(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
	}, workflow.PurchaseWorkflow, in)
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		return nil
	}
	return err
}

func (d *TemporalDispatcher) SignalReassignLot(ctx context.Context, workflowID string, req domain.ReassignLotRequest) error {
	uh, err := d.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		UpdateName:   workflow.UpdateReassignLot,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		var assigned string
		if uerr := uh.Get(ctx, &assigned); uerr == nil {
			return nil
		} else if strings.Contains(uerr.Error(), "already closed") {
			return uerr
		}
	}
	return d.Client.SignalWorkflow(ctx, workflowID, "", workflow.SignalReassignLot, req)
}

func (d *TemporalDispatcher) TriggerSupervisor(ctx context.Context, tenantID string, ev workflow.SupervisorEvent) error {
	_, err := d.Client.SignalWithStartWorkflow(ctx,
		workflow.SupervisorWorkflowID(tenantID),
		workflow.SignalSupervisorEvent, ev,
		client.StartWorkflowOptions{
			ID:                    workflow.SupervisorWorkflowID(tenantID),
			TaskQueue:             d.queue(),
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		},
		workflow.FactorySupervisorWorkflow,
		workflow.SupervisorState{TenantID: tenantID},
	)
	return err
}

// DirectiveRequest is an owner/manager instruction or question to the Company Manager.
type DirectiveRequest struct {
	TenantID   string `json:"tenant_id"`
	SenderRole string `json:"sender_role"` // owner | manager | karigar
	Prompt     string `json:"prompt"`
}

// HandoffStep represents one agent-to-agent message sent during orchestration.
type HandoffStep struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Topic string `json:"topic"`
	Body  string `json:"body"`
}

// DirectiveResponse captures the outcome, multi-agent handoff chain, and
// audit/security telemetry for one Company Manager turn.
type DirectiveResponse struct {
	Mode         string        `json:"mode"` // "action" | "query"
	Directive    string        `json:"directive"`
	Harness      string        `json:"harness"`
	Answer       string        `json:"answer"`
	Highlights   []string      `json:"highlights,omitempty"`
	ThreadID     string        `json:"thread_id,omitempty"`
	Handoffs     []HandoffStep `json:"handoffs,omitempty"`
	ActionsTaken []string      `json:"actions_taken,omitempty"`
	ToolsAllowed []string      `json:"tools_allowed"`
	BlockedTools []string      `json:"blocked_tools"`
	LatencyMs    int           `json:"latency_ms"`
	Source       string        `json:"source"`
	Verified     bool          `json:"verified"`
}

// Manager is Kedon's end-to-end Company Manager Orchestrator.
type Manager struct {
	Store      *ledger.Store
	Harness    *harness.Engine
	Dispatcher Dispatcher
	Runner     *agent.Runner
}

// New constructs a Company Manager wired to the ledger, harness engine, and Temporal.
func New(store *ledger.Store, h *harness.Engine, d Dispatcher, runner *agent.Runner) *Manager {
	if h == nil {
		h = harness.NewEngine(store, runner)
	}
	return &Manager{Store: store, Harness: h, Dispatcher: d, Runner: runner}
}

// ClassifyDirective distinguishes actionable company-management directives
// from read-only Q&A queries (which route to intent-scoped read-only harnesses).
// Questions ("can we...", "should we...", trailing "?") NEVER mutate state.
func ClassifyDirective(prompt string) string {
	low := strings.ToLower(strings.TrimSpace(prompt))
	if strings.HasSuffix(low, "?") ||
		containsAny(low, "can we ", "should we ", "would we ", "could we ", "what if ", "how much ", "where am i ") {
		return DirectiveQuery
	}
	switch {
	case containsAny(low, "reassign lot", "move lot", "shift lot", "transfer lot"):
		return DirectiveReassignLot
	case containsAny(low, "take an order", "create order", "place order", "new order for", "book order", "start order"):
		return DirectiveCreateOrder
	case containsAny(low, "restock", "procure", "purchase order", "fix low stock", "order fabric", "buy fabric") ||
		(strings.Contains(low, "order") && containsAny(low, "cambric", "cotton", "fabric", "meters", " m ") && !containsAny(low, "kurt", "shirt", "dress", "pcs", "pieces")):
		return DirectiveProcureStock
	case containsAny(low, "company brief", "health check", "manage factory", "fix bottlenecks", "coordinate teams", "full status", "company manager", "run company"):
		return DirectiveCompanyBrief
	default:
		return DirectiveQuery
	}
}

// Direct executes either a multi-agent management directive or delegates a
// read-only question to the appropriate intent-scoped harness.
func (m *Manager) Direct(ctx context.Context, req DirectiveRequest) (DirectiveResponse, error) {
	start := time.Now()
	if strings.TrimSpace(req.Prompt) == "" {
		return DirectiveResponse{}, errors.New("prompt is required")
	}
	// Fail-closed Layer 0 RBAC: missing sender_role is NEVER elevated to owner.
	role := strings.ToLower(strings.TrimSpace(req.SenderRole))

	kind := ClassifyDirective(req.Prompt)
	if kind == DirectiveQuery {
		q, err := m.Harness.Ask(ctx, harness.AskRequest{TenantID: req.TenantID, SenderRole: role, Prompt: req.Prompt})
		if err != nil {
			return DirectiveResponse{}, err
		}
		return DirectiveResponse{
			Mode: "query", Directive: string(q.Intent), Harness: q.Harness, Answer: q.Answer,
			Highlights: q.Highlights, ToolsAllowed: q.ToolsAllowed, BlockedTools: q.BlockedTools,
			LatencyMs: q.LatencyMs, Source: q.Source, Verified: q.Verified,
		}, nil
	}

	// Layer 0 RBAC: only owner or manager can issue state-changing company directives.
	if !slices.Contains([]string{"owner", "manager"}, role) {
		if m.Store != nil {
			_ = m.Store.RecordHarnessRun(ctx, ledger.HarnessRun{
				TenantID: req.TenantID, HarnessName: "company_manager", Intent: kind,
				SenderRole: role, Prompt: req.Prompt, Answer: "RBAC_DENIED",
				BlockedTools: []string{"rbac_denied"}, LatencyMs: int(time.Since(start).Milliseconds()),
				Source: "rbac-guard", Verified: false,
			})
		}
		return DirectiveResponse{}, fmt.Errorf("%w: role %q cannot execute %s directive", harness.ErrForbidden, role, kind)
	}

	threadID := fmt.Sprintf("mgr-%s-%d", strings.ToLower(kind), time.Now().UnixNano())
	var resp DirectiveResponse
	var err error
	switch kind {
	case DirectiveCreateOrder:
		resp, err = m.handleCreateOrder(ctx, req.TenantID, threadID, req.Prompt)
	case DirectiveProcureStock:
		resp, err = m.handleProcureStock(ctx, req.TenantID, threadID, req.Prompt)
	case DirectiveReassignLot:
		resp, err = m.handleReassignLot(ctx, req.TenantID, threadID, req.Prompt)
	case DirectiveCompanyBrief:
		resp, err = m.handleCompanyBrief(ctx, req.TenantID, threadID)
	}
	if err != nil {
		return DirectiveResponse{}, err
	}

	resp.Mode = "action"
	resp.Directive = kind
	resp.ThreadID = threadID
	resp.LatencyMs = int(time.Since(start).Milliseconds())
	resp.BlockedTools = []string{}
	resp.Verified = true
	if resp.Source == "" {
		resp.Source = "company-manager"
	}

	if m.Store != nil {
		_ = m.Store.RecordHarnessRun(ctx, ledger.HarnessRun{
			TenantID: req.TenantID, HarnessName: resp.Harness, Intent: resp.Directive,
			SenderRole: role, Prompt: req.Prompt, Answer: resp.Answer,
			ToolsAllowed: resp.ToolsAllowed, ToolsCalled: resp.ActionsTaken, BlockedTools: resp.BlockedTools,
			Steps: len(resp.Handoffs), LatencyMs: resp.LatencyMs, Source: resp.Source, Verified: true,
		})
	}
	return resp, nil
}

// -------------------------------------------- 1. CREATE_ORDER Orchestration

func (m *Manager) handleCreateOrder(ctx context.Context, tenantID, threadID, prompt string) (DirectiveResponse, error) {
	buyer, item, sku, qty, unitPaise, days := parseCreateOrderPrompt(prompt)
	policy := m.policyFor(ctx, tenantID)
	now := time.Now()
	due := now.Add(policy.Days(days))
	as := domain.AssessOrder(policy, qty, unitPaise, now, due)
	neededMeters := math.Round(float64(qty)*policy.FabricMetersPerPiece*100) / 100

	var handoffs []HandoffStep
	var actions []string

	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentSales, "new_order_intake",
		fmt.Sprintf("Evaluate incoming order for %s: %d %s @ %s due in %d days.", buyer, qty, item, domain.Rupees(unitPaise), days)))

	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSales, domain.AgentFabric, "stock_check",
		fmt.Sprintf("Priced %s (%s value, margin %s / %.1f%%). Check %.0f m of %s before launch.",
			buyer, domain.Rupees(as.OrderValuePaise), domain.Rupees(as.MarginPaise), as.MarginPct, neededMeters, sku)))

	var availMeters float64
	if m.Store != nil {
		if stock, err := m.Store.ListStock(ctx, tenantID); err == nil {
			for _, s := range stock {
				if s.SKU == sku {
					availMeters = s.Available
				}
			}
		}
	}

	var orderCode string
	if m.Store != nil {
		o, err := m.Store.CreateOrder(ctx, ledger.NewOrder{
			TenantID: tenantID, BuyerName: buyer, BuyerPhone: "+91-98310-77777",
			ItemName: item, FabricSKU: sku, Quantity: qty, UnitPricePaise: unitPaise, DueDate: due,
		})
		if err != nil {
			return DirectiveResponse{}, err
		}
		orderCode = o.Code
		actions = append(actions, "create_order:"+o.Code)

		if m.Dispatcher != nil {
			if err := m.Dispatcher.StartOrder(ctx, o.WorkflowID, domain.OrderInput{
				TenantID: tenantID, OrderID: o.ID, OrderCode: o.Code, BuyerName: o.BuyerName, BuyerPhone: o.BuyerPhone,
				ItemName: o.ItemName, FabricSKU: o.FabricSKU, Quantity: o.Quantity, UnitPricePaise: o.UnitPricePaise,
				DueDate: o.DueDate, Policy: policy,
			}); err != nil {
				return DirectiveResponse{}, fmt.Errorf("start order workflow: %w", err)
			}
			actions = append(actions, "start_workflow:"+o.WorkflowID)
		}
		_ = m.Store.PublishContext(ctx, ledger.UpsertContextInput{
			TenantID: tenantID, Scope: "order:" + o.Code, Key: "manager_intake",
			AuthorAgent: domain.AgentSupervisor, Severity: "INFO",
			Summary: fmt.Sprintf("Launched %s for %s (%d %s @ %s, margin %.1f%%, %.0f m %s).",
				o.Code, buyer, qty, item, domain.Rupees(unitPaise), as.MarginPct, neededMeters, sku),
			Data: map[string]any{"buyer": buyer, "qty": qty, "sku": sku, "margin_pct": as.MarginPct},
		})
	} else {
		orderCode = "K-SIM"
		actions = append(actions, "simulate_order:"+orderCode)
	}

	// If fabric is short for this order, proactively coordinate Purchase Agent too!
	if m.Store != nil && availMeters < neededMeters && m.Dispatcher != nil {
		short := math.Ceil(neededMeters-availMeters) + 200
		poKey := fmt.Sprintf("po-%s-%s-%s", orderCode, sku, uuid.NewString()[:8])
		handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentFabric, domain.AgentPurchase, "low_stock",
			fmt.Sprintf("Order %s needs %.0f m of %s (only %.0f m available). Launching PO for %.0f m.", orderCode, neededMeters, sku, availMeters, short)))
		if err := m.Dispatcher.StartPurchase(ctx, "po:"+tenantID+":"+poKey, workflow.PurchaseInput{
			TenantID: tenantID, SKU: sku, SupplierName: "Surat Textile Mills", Meters: short,
			TriggeredBy: domain.AgentSupervisor, ThreadID: threadID, IdempotencyKey: poKey, Policy: policy,
		}); err != nil {
			return DirectiveResponse{}, fmt.Errorf("auto-start purchase workflow: %w", err)
		}
		actions = append(actions, fmt.Sprintf("start_purchase:%.0fm:%s", short, sku))
	} else {
		handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentFabric, domain.AgentOrder, "fabric_ready",
			fmt.Sprintf("Warehouse verified %.0f m of %s ready for %s. OrderWorkflow launched end-to-end.", availMeters, sku, orderCode)))
	}

	ans := fmt.Sprintf("Company Manager launched order %s for %s (%d %s @ %s, value %s, you keep %s / %.1f%%). Sales → Fabric → Order agents coordinated end-to-end.",
		orderCode, buyer, qty, item, domain.Rupees(unitPaise), domain.Rupees(as.OrderValuePaise), domain.Rupees(as.MarginPaise), as.MarginPct)
	return DirectiveResponse{
		Harness: "manager_order_intake", Answer: ans, Handoffs: handoffs, ActionsTaken: actions,
		Highlights: []string{
			fmt.Sprintf("Order %s started on Temporal", orderCode),
			fmt.Sprintf("Margin: %s (%.1f%%) · %d of %d days", domain.Rupees(as.MarginPaise), as.MarginPct, as.DaysNeeded, as.DaysAvailable),
			fmt.Sprintf("Fabric: %.0f m %s needed (%.0f m available)", neededMeters, sku, availMeters),
		},
		ToolsAllowed: []string{"assess_order", "check_fabric_stock", "create_order", "start_order_workflow", "start_purchase_workflow"},
	}, nil
}

// ------------------------------------------- 2. PROCURE_STOCK Orchestration

func (m *Manager) handleProcureStock(ctx context.Context, tenantID, threadID, prompt string) (DirectiveResponse, error) {
	sku, meters := parseProcurePrompt(prompt)
	policy := m.policyFor(ctx, tenantID)
	costPaise := int64(math.Round(meters * float64(policy.FabricCostPaisePerMeter)))
	poKey := fmt.Sprintf("mgr-po-%s-%s", sku, uuid.NewString()[:8])
	wfID := "po:" + tenantID + ":" + poKey

	var handoffs []HandoffStep
	var actions []string

	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentFabric, "procurement_check",
		fmt.Sprintf("Directive received: replenish %.0f m of %s (est. %s).", meters, sku, domain.Rupees(costPaise))))
	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentFabric, domain.AgentPurchase, "raise_po",
		fmt.Sprintf("Dispatching durable PurchaseWorkflow for %.0f m of %s from Surat Textile Mills.", meters, sku)))

	if m.Dispatcher != nil {
		if err := m.Dispatcher.StartPurchase(ctx, wfID, workflow.PurchaseInput{
			TenantID: tenantID, SKU: sku, SupplierName: "Surat Textile Mills", Meters: meters,
			TriggeredBy: domain.AgentSupervisor, ThreadID: threadID, IdempotencyKey: poKey, Policy: policy,
		}); err != nil {
			return DirectiveResponse{}, fmt.Errorf("start purchase workflow: %w", err)
		}
		actions = append(actions, "start_purchase:"+wfID)
	} else {
		actions = append(actions, fmt.Sprintf("planned_purchase:%.0fm:%s", meters, sku))
	}

	if m.Store != nil {
		_ = m.Store.PublishContext(ctx, ledger.UpsertContextInput{
			TenantID: tenantID, Scope: "sku:" + sku, Key: "procurement_requested",
			AuthorAgent: domain.AgentSupervisor, Severity: "INFO",
			Summary: fmt.Sprintf("Company Manager dispatched Purchase Agent for %.0f m of %s (%s).", meters, sku, domain.Rupees(costPaise)),
			Data:    map[string]any{"sku": sku, "meters": meters, "cost_paise": costPaise, "workflow_id": wfID},
		})
	}

	ans := fmt.Sprintf("Purchase Agent dispatched for %.0f m of %s (estimated %s). Fabric will auto-restock into the warehouse once supplier delivery lands (or after owner tap if above limit).",
		meters, sku, domain.Rupees(costPaise))
	return DirectiveResponse{
		Harness: "manager_procurement", Answer: ans, Handoffs: handoffs, ActionsTaken: actions,
		Highlights: []string{
			fmt.Sprintf("Workflow: %s", wfID),
			fmt.Sprintf("Quantity: %.0f m of %s · Est. %s", meters, sku, domain.Rupees(costPaise)),
		},
		ToolsAllowed: []string{"get_fabric_stock", "start_purchase_workflow", "publish_shared_context"},
	}, nil
}

// -------------------------------------------- 3. REASSIGN_LOT Orchestration

func (m *Manager) handleReassignLot(ctx context.Context, tenantID, threadID, prompt string) (DirectiveResponse, error) {
	lotCode, targetName := parseReassignPrompt(prompt)
	if lotCode == "" || targetName == "" {
		return DirectiveResponse{}, errors.New("specify both lot code and karigar name, e.g. 'Reassign lot M0054 to Nasreen'")
	}
	if m.Store == nil {
		return DirectiveResponse{}, errors.New("ledger store unavailable")
	}
	lot, err := m.Store.FindLot(ctx, tenantID, lotCode)
	if err != nil {
		return DirectiveResponse{}, fmt.Errorf("lot %s not found: %w", lotCode, err)
	}
	if lot.Status != domain.LotIssued && lot.Status != domain.LotLate {
		return DirectiveResponse{}, fmt.Errorf("lot %s is already %s and cannot be reassigned", lot.LotCode, lot.Status)
	}
	target, targetRole, err := m.Store.FindKarigarByName(ctx, tenantID, targetName)
	if err != nil {
		return DirectiveResponse{}, fmt.Errorf("karigar %q not found: %w", targetName, err)
	}
	policy := m.policyFor(ctx, tenantID)
	for _, st := range policy.Stages {
		if st.Name == lot.Stage && st.Role != "" && targetRole != st.Role {
			return DirectiveResponse{}, fmt.Errorf("cannot reassign %s lot %s to %s (role %q, requires %q)", lot.Stage, lot.LotCode, target.Name, targetRole, st.Role)
		}
	}

	var handoffs []HandoffStep
	var actions []string

	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentPeople, "reassign_request",
		fmt.Sprintf("Validate moving lot %s (%s, currently with %s) → %s (active lots: %d, rework: %d).",
			lot.LotCode, lot.Stage, lot.KarigarName, target.Name, target.ActiveLots, target.ReworkCount)))
	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentPeople, domain.AgentWork, "reassign_signal",
		fmt.Sprintf("Signaling LotWorkflow %s to transfer custody from %s → %s and reset SLA.", lot.WorkflowID, lot.KarigarName, target.Name)))

	if m.Dispatcher != nil {
		req := domain.ReassignLotRequest{
			IdempotencyKey: fmt.Sprintf("mgr-reassign-%s-%s", lot.LotCode, uuid.NewString()[:8]),
			ToKarigarID:    target.ID,
			ToKarigarName:  target.Name,
			ToKarigarPhone: target.Phone,
			Reason:         "Company Manager directive",
		}
		if err := m.Dispatcher.SignalReassignLot(ctx, lot.WorkflowID, req); err != nil {
			return DirectiveResponse{}, fmt.Errorf("signal lot workflow: %w", err)
		}
		actions = append(actions, fmt.Sprintf("signal_reassign:%s->%s", lot.LotCode, target.Name))
	}

	_ = m.Store.PublishContext(ctx, ledger.UpsertContextInput{
		TenantID: tenantID, Scope: "lot:" + lot.LotCode, Key: "reassignment",
		AuthorAgent: domain.AgentSupervisor, Severity: "INFO",
		Summary: fmt.Sprintf("Reassigned lot %s from %s → %s via live Temporal signal.", lot.LotCode, lot.KarigarName, target.Name),
		Data:    map[string]any{"from": lot.KarigarName, "to": target.Name},
	})

	ans := fmt.Sprintf("Signaled Work-Order Agent for lot %s (%s): reassigned live from %s → %s with a fresh SLA.",
		lot.LotCode, lot.Stage, lot.KarigarName, target.Name)
	return DirectiveResponse{
		Harness: "manager_reassign_lot", Answer: ans, Handoffs: handoffs, ActionsTaken: actions,
		Highlights: []string{
			fmt.Sprintf("Lot %s: %s → %s", lot.LotCode, lot.KarigarName, target.Name),
			fmt.Sprintf("Target workload: %d active lots, %d historical rework", target.ActiveLots, target.ReworkCount),
		},
		ToolsAllowed: []string{"find_lot", "find_karigar", "signal_reassign_lot", "publish_shared_context"},
	}, nil
}

// ------------------------------------------- 4. COMPANY_BRIEF Orchestration

func (m *Manager) handleCompanyBrief(ctx context.Context, tenantID, threadID string) (DirectiveResponse, error) {
	var (
		snap   ledger.FactorySnapshot
		stock  []ledger.StockItem
		shared []ledger.ContextEntry
		mems   []ledger.Memory
		dash   ledger.Dashboard
		policy = m.policyFor(ctx, tenantID)
	)
	if m.Store != nil {
		// Parallel fan-out across every department's data using Go errgroup.
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error { var err error; snap, err = m.Store.FactorySnapshot(gctx, tenantID); return err })
		g.Go(func() error { var err error; stock, err = m.Store.ListStock(gctx, tenantID); return err })
		g.Go(func() error {
			var err error
			shared, err = m.Store.ReadSharedContext(gctx, tenantID, nil, 12)
			return err
		})
		g.Go(func() error { var err error; mems, err = m.Store.RecallMemories(gctx, tenantID, "", "", 8); return err })
		g.Go(func() error { var err error; dash, err = m.Store.Dashboard(gctx, tenantID); return err })
		if err := g.Wait(); err != nil {
			return DirectiveResponse{}, err
		}
	}

	var handoffs []HandoffStep
	var actions []string
	var highlights []string

	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentSales, "dept_sync",
		fmt.Sprintf("Sales sync: %d active orders, %d open lots (%d late).", snap.ActiveOrders, snap.OpenLots, snap.LateLots)))
	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentFinance, "dept_sync",
		fmt.Sprintf("Finance sync: %s paid out, %s leaks caught, %d overdue invoices.",
			domain.Rupees(dash.Stats.PaidPaise), domain.Rupees(dash.Stats.LeaksFoundPaise), len(snap.OverdueInvoices))))
	handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentPeople, "dept_sync",
		fmt.Sprintf("People sync: %d quality alerts, %d long-term memories active.", len(snap.QualityAlerts), len(mems))))

	highlights = append(highlights,
		fmt.Sprintf("Operations: %d active orders · %d open lots (%d late) · %d awaiting tap", snap.ActiveOrders, snap.OpenLots, snap.LateLots, snap.OpenEscalations),
		fmt.Sprintf("Finance: %s paid · %s leaks blocked/caught", domain.Rupees(dash.Stats.PaidPaise), domain.Rupees(dash.Stats.LeaksFoundPaise)),
		fmt.Sprintf("Shared Context: %d live blackboard facts synced across agents", len(shared)),
	)

	// Proactive autonomous remediation: if any SKU is below reorder point, spawn PurchaseWorkflow!
	for _, s := range stock {
		if s.LowStock {
			poKey := fmt.Sprintf("brief-po-%s-%s", s.SKU, uuid.NewString()[:8])
			handoffs = append(handoffs, m.handoff(ctx, tenantID, threadID, domain.AgentSupervisor, domain.AgentPurchase, "auto_replenish",
				fmt.Sprintf("SKU %s is low (%.0f m <= %.0f m). Auto-triggering PurchaseWorkflow for 400 m.", s.SKU, s.Available, s.ReorderPoint)))
			if m.Dispatcher != nil {
				if err := m.Dispatcher.StartPurchase(ctx, "po:"+tenantID+":"+poKey, workflow.PurchaseInput{
					TenantID: tenantID, SKU: s.SKU, SupplierName: "Surat Textile Mills", Meters: 400,
					TriggeredBy: domain.AgentSupervisor, ThreadID: threadID, IdempotencyKey: poKey, Policy: policy,
				}); err != nil {
					return DirectiveResponse{}, fmt.Errorf("auto-purchase %s: %w", s.SKU, err)
				}
				actions = append(actions, "auto_purchase:"+s.SKU)
			}
			highlights = append(highlights, fmt.Sprintf("Auto-restock triggered: %s (400 m)", s.SKU))
		}
	}

	if m.Dispatcher != nil {
		if err := m.Dispatcher.TriggerSupervisor(ctx, tenantID, workflow.SupervisorEvent{
			Kind: "standup", Key: "mgr-brief:" + threadID,
		}); err != nil {
			return DirectiveResponse{}, fmt.Errorf("trigger supervisor standup: %w", err)
		}
		actions = append(actions, "trigger_supervisor:standup")
	}

	summary := fmt.Sprintf("Company health check complete: %d active orders, %d open lots (%d late), %s leaks caught, %d low-stock SKUs, %d quality alerts. Synced %d shared-context entries across all agents.",
		snap.ActiveOrders, snap.OpenLots, snap.LateLots, domain.Rupees(dash.Stats.LeaksFoundPaise), len(snap.LowStock), len(snap.QualityAlerts), len(shared))

	if m.Store != nil {
		_ = m.Store.PublishContext(ctx, ledger.UpsertContextInput{
			TenantID: tenantID, Scope: "company", Key: "executive_brief",
			AuthorAgent: domain.AgentSupervisor, Severity: "INFO",
			Summary: summary,
			Data:    map[string]any{"active_orders": snap.ActiveOrders, "late_lots": snap.LateLots, "low_stock": len(snap.LowStock)},
		})
	}

	return DirectiveResponse{
		Harness: "manager_company_brief", Answer: summary, Highlights: highlights,
		Handoffs: handoffs, ActionsTaken: actions,
		ToolsAllowed: []string{"factory_snapshot", "get_fabric_stock", "read_shared_context", "start_purchase_workflow", "trigger_supervisor"},
	}, nil
}

func (m *Manager) handoff(ctx context.Context, tenantID, threadID, from, to, topic, body string) HandoffStep {
	step := HandoffStep{From: from, To: to, Topic: topic, Body: body}
	if m.Store != nil {
		_ = m.Store.PostAgentMessage(ctx, ledger.NewAgentMessage{
			TenantID: tenantID, ThreadID: threadID, FromAgent: from, ToAgent: to, Topic: topic, Body: body,
			DedupeKey: fmt.Sprintf("%s:%s->%s:%s:%d", threadID, from, to, topic, time.Now().UnixNano()),
		})
	}
	return step
}

func (m *Manager) policyFor(ctx context.Context, tenantID string) domain.Policy {
	if m.Store != nil {
		if t, err := m.Store.GetTenant(ctx, tenantID); err == nil {
			return t.Policy
		}
	}
	return domain.DefaultPolicy()
}

// ------------------------------------------------------------ Prompt parsers

var (
	reOrderFor  = regexp.MustCompile(`(?i)(?:for)\s+([A-Z][A-Za-z0-9 &.-]{1,30}?)(?:\s*[:,]|\s+\d|\s+at\b|\s+due\b|$)`)
	reOrderQty  = regexp.MustCompile(`(?i)\b([\d,]+)\s*(kurt[aie]s?|shirts?|dresses?|tops?|pcs|pieces)\b`)
	reOrderRs   = regexp.MustCompile(`(?i)(?:₹|rs\.?|at\s*₹?|@\s*₹?)\s*([\d,]+(?:\.\d{1,2})?)`)
	reOrderDays = regexp.MustCompile(`(?i)\b(?:in|within|due in)\s+(\d+)\s*days?\b`)
	reProcMtr   = regexp.MustCompile(`(?i)\b([\d,]+(?:\.\d+)?)\s*(?:m|mtr|meters?|metres?)\b`)
	reLotCode   = regexp.MustCompile(`(?i)\b(M\d{4,})\b`)
	reToKarigar = regexp.MustCompile(`(?i)\bto\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+)?)`)
)

func parseCreateOrderPrompt(prompt string) (buyer, item, sku string, qty int, unitPaise int64, days int) {
	buyer, item, sku, qty, unitPaise, days = "Walk-in Buyer", "kurtas", "cambric-ivory", 150, 45000, 30
	if m := reOrderFor.FindStringSubmatch(prompt); m != nil {
		buyer = strings.TrimSpace(m[1])
	}
	if m := reOrderQty.FindStringSubmatch(prompt); m != nil {
		if n, err := strconv.Atoi(strings.ReplaceAll(m[1], ",", "")); err == nil && n > 0 {
			qty = n
		}
		if w := strings.ToLower(m[2]); w != "pcs" && w != "pieces" {
			item = w
		}
	}
	if m := reOrderRs.FindStringSubmatch(prompt); m != nil {
		if f, err := strconv.ParseFloat(strings.ReplaceAll(m[1], ",", ""), 64); err == nil && f > 0 {
			unitPaise = int64(math.Round(f * 100))
		}
	}
	if m := reOrderDays.FindStringSubmatch(prompt); m != nil {
		if d, err := strconv.Atoi(m[1]); err == nil && d > 0 {
			days = d
		}
	}
	if strings.Contains(strings.ToLower(prompt), "cotton") || strings.Contains(strings.ToLower(prompt), "printed") {
		sku = "cotton-printed"
	}
	return
}

func parseProcurePrompt(prompt string) (sku string, meters float64) {
	sku, meters = "cambric-ivory", 400
	if strings.Contains(strings.ToLower(prompt), "cotton") || strings.Contains(strings.ToLower(prompt), "printed") {
		sku = "cotton-printed"
	}
	if m := reProcMtr.FindStringSubmatch(prompt); m != nil {
		if f, err := strconv.ParseFloat(strings.ReplaceAll(m[1], ",", ""), 64); err == nil && f > 0 {
			meters = f
		}
	}
	return
}

func parseReassignPrompt(prompt string) (lotCode, targetName string) {
	if m := reLotCode.FindStringSubmatch(prompt); m != nil {
		lotCode = strings.ToUpper(m[1])
	}
	if m := reToKarigar.FindStringSubmatch(prompt); m != nil {
		targetName = strings.TrimSpace(m[1])
	}
	return
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
