package workflow

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

// StageResult summarises one production stage.
type StageResult struct {
	Stage     string      `json:"stage"`
	PiecesIn  int         `json:"pieces_in"`
	PiecesOut int         `json:"pieces_out"`
	PaidPaise int64       `json:"paid_paise"`
	Lots      []LotResult `json:"lots"`
}

// OrderState is what the Order agent reports when queried, live.
type OrderState struct {
	Status        string             `json:"status"`
	Stage         string             `json:"stage"`
	Pieces        int                `json:"pieces"`
	StockReserved bool               `json:"stock_reserved"`
	Assessment    *domain.Assessment `json:"assessment,omitempty"`
	Stages        []StageResult      `json:"stages"`
	WaitingOn     string             `json:"waiting_on,omitempty"`
	timeline
}

// OrderResult is the Order agent's final report.
type OrderResult struct {
	Status string     `json:"status"`
	Pieces int        `json:"pieces"`
	PnL    ledger.PnL `json:"pnl"`
}

// OrderWorkflow is the Order agent: it runs one buyer order from "can we take
// it?" to "money in the bank", orchestrating the rest of the fleet.
//
// Warehouse fabric is reserved under a ~2ms Postgres row lock BEFORE production
// starts. If the order is cancelled or fails before fabric is consumed, a Saga
// compensation releases those meters back to the warehouse using a disconnected
// context so cleanup succeeds even on workflow cancellation.
func OrderWorkflow(ctx workflow.Context, in domain.OrderInput) (OrderResult, error) {
	st := &OrderState{Status: domain.OrderPendingApproval, Pieces: in.Quantity}
	if err := workflow.SetQueryHandler(ctx, QueryState, func() (*OrderState, error) { return st, nil }); err != nil {
		return OrderResult{}, err
	}
	ctx = withTenantPriority(withActivityDefaults(ctx), in.TenantID, 3)
	if err := in.Policy.Validate(); err != nil {
		return OrderResult{}, temporal.NewNonRetryableApplicationError(err.Error(), "BadPolicy", err)
	}
	sku := in.FabricSKU
	if sku == "" {
		sku = "cambric-ivory"
	}
	neededMeters := math.Round(float64(in.Quantity)*in.Policy.FabricMetersPerPiece*100) / 100
	reserveKey := "reserve:" + in.OrderID

	// Saga state + compensation: registered BEFORE ReserveStock executes so even
	// if cancellation arrives mid-ReserveStock commit, idempotent ReleaseStock
	// cleans up safely (and ReleaseStock refuses to release if CONSUME exists).
	reserveAttempted, stockReserved, stockConsumed := false, false, false
	compensateStock := func(reason string) {
		if !reserveAttempted || stockConsumed {
			return
		}
		discCtx, _ := workflow.NewDisconnectedContext(ctx)
		discCtx = withTenantPriority(withActivityDefaults(discCtx), in.TenantID, 1)
		var released bool
		_ = workflow.ExecuteActivity(discCtx, acts.ReleaseStock, activities.StockInput{
			TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
			SKU: sku, Meters: neededMeters, IdempotencyKey: "release:" + in.OrderID, ReserveKey: reserveKey,
		}).Get(discCtx, &released)
		if released {
			stockReserved, st.StockReserved = false, false
			st.add(ctx, domain.AgentFabric, "Released %.2f m of %s (%s)", neededMeters, sku, reason)
		}
	}

	// Listen for external buyer/owner cancellation signal (ignored once dispatched).
	cancelled, dispatched := false, false
	cancelReason := ""
	runCtx, cancelRun := workflow.WithCancel(ctx)
	workflow.Go(ctx, func(gctx workflow.Context) {
		ch := workflow.GetSignalChannel(gctx, SignalCancelOrder)
		var reason string
		ch.Receive(gctx, &reason)
		if dispatched {
			return // already shipped; do not cancel or forfeit invoicing
		}
		cancelled = true
		if reason == "" {
			reason = "cancelled by buyer/owner"
		}
		cancelReason = reason
		cancelRun()
	})
	defer cancelRun()

	isCancelled := func() bool { return cancelled || ctx.Err() != nil }

	handleCancel := func() (OrderResult, error) {
		if cancelReason == "" {
			cancelReason = "workflow cancelled"
		}
		compensateStock(cancelReason)
		discCtx, _ := workflow.NewDisconnectedContext(ctx)
		discCtx = withTenantPriority(withActivityDefaults(discCtx), in.TenantID, 1)
		// DDQ Finding #11: close any still-open ISSUED/LATE lots on mid-production cancel.
		var closedLots int
		_ = workflow.ExecuteActivity(discCtx, acts.CancelOpenLots, activities.CancelOpenLotsInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Reason: cancelReason,
		}).Get(discCtx, &closedLots)
		msg := fmt.Sprintf("Order %s cancelled (%s). Reserved fabric released if unconsumed.", in.OrderCode, cancelReason)
		st.Status, st.Stage = domain.OrderCancelled, ""
		st.add(ctx, domain.AgentOrder, "%s", msg)
		err := workflow.ExecuteActivity(discCtx, acts.SetOrderStatus, activities.StatusInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Status: domain.OrderCancelled, Stage: "",
			Agent: domain.AgentOrder, Message: msg, DedupeKey: "cancelled:" + in.OrderID,
		}).Get(discCtx, nil)
		return OrderResult{Status: domain.OrderCancelled}, err
	}

	status := func(s, stage, agent, msg, key string) error {
		st.Status, st.Stage = s, stage
		st.add(ctx, agent, "%s", msg)
		return workflow.ExecuteActivity(runCtx, acts.SetOrderStatus, activities.StatusInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Status: s, Stage: stage, Agent: agent, Message: msg, DedupeKey: key,
		}).Get(runCtx, nil)
	}

	// 1. Sales/Order agent: price and schedule it. Pure arithmetic, no LLM.
	var as domain.Assessment
	if err := workflow.ExecuteActivity(runCtx, acts.AssessOrder, activities.AssessInput{Order: in, Now: workflow.Now(ctx)}).Get(runCtx, &as); err != nil {
		if isCancelled() {
			return handleCancel()
		}
		return OrderResult{}, err
	}
	st.Assessment = &as

	// 2. Only bother the owner if the policy says this order is unusual.
	if !as.AutoAccept {
		d, err := askOwner(runCtx, in.Policy, activities.EscalateInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentSales, Kind: "order_approval",
			Question: fmt.Sprintf("Take order %s — %d %s for %s at %s each (you keep %s, %.1f%%)? Flagged because %s.",
				in.OrderCode, in.Quantity, in.ItemName, in.BuyerName, domain.Rupees(in.UnitPricePaise),
				domain.Rupees(as.MarginPaise), as.MarginPct, strings.Join(as.Reasons, "; ")),
			Options: []string{domain.DecisionApprove, domain.DecisionReject}, Context: as,
			DedupeKey: "order-approval:" + in.OrderID,
		}, &st.WaitingOn)
		if err != nil {
			if isCancelled() {
				return handleCancel()
			}
			return OrderResult{}, err
		}
		if d.Decision != domain.DecisionApprove {
			err := status(domain.OrderRejected, "", domain.AgentSales, "Owner declined order "+in.OrderCode+".", "rejected:"+in.OrderID)
			return OrderResult{Status: domain.OrderRejected}, err
		}
		st.add(ctx, domain.AgentSales, "Owner approved the order")
	}

	// 3. Fabric agent: reserve warehouse stock under a ~2ms Postgres row lock
	// so two concurrent orders can never oversell the same roll.
	if neededMeters > 0 {
		for restockRound := 1; ; restockRound++ {
			reserveAttempted = true
			var res ledger.StockReservationResult
			err := workflow.ExecuteActivity(runCtx, acts.ReserveStock, activities.StockInput{
				TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
				SKU: sku, Meters: neededMeters, IdempotencyKey: reserveKey,
			}).Get(runCtx, &res)
			if err != nil {
				if isCancelled() {
					return handleCancel()
				}
				// DDQ Finding #11: unknown fabric SKU must reject cleanly instead of
				// hanging/failing in PENDING_APPROVAL.
				var appErr *temporal.ApplicationError
				if temporal.IsApplicationError(err) && errors.As(err, &appErr) && appErr.Type() == "UnknownSKU" {
					_ = status(domain.OrderRejected, "", domain.AgentFabric,
						fmt.Sprintf("Rejected order %s: unknown fabric SKU %q.", in.OrderCode, sku),
						"unknown-sku:"+in.OrderID)
					return OrderResult{Status: domain.OrderRejected}, nil
				}
				return OrderResult{}, err
			}
			if res.Reserved {
				stockReserved, st.StockReserved = true, true
				st.add(ctx, domain.AgentFabric, "Reserved %.2f m of %s (%.2f m left)", neededMeters, sku, res.AvailableAfter)
				if res.LowStockAlert && workflow.GetVersion(ctx, "order-bus-low-stock", workflow.DefaultVersion, 1) >= 1 {
					detail := fmt.Sprintf("Order %s pushed %s down to %.2f m (below reorder point)", in.OrderCode, sku, res.AvailableAfter)
					publishContext(runCtx, activities.PublishContextInput{
						TenantID:    in.TenantID,
						Scope:       "sku:" + sku,
						Key:         "low_stock",
						AuthorAgent: domain.AgentFabric,
						Severity:    "WARN",
						Summary:     detail,
						Data:        map[string]any{"sku": sku, "order_code": in.OrderCode, "available_after": res.AvailableAfter},
					})
					postAgentMsg(runCtx, activities.AgentMessageInput{
						TenantID:  in.TenantID,
						ThreadID:  "order:" + in.OrderCode,
						FromAgent: domain.AgentFabric,
						ToAgent:   domain.AgentSupervisor,
						Topic:     "low_stock",
						Body:      detail + ". Requesting replenishment PO.",
						Payload:   map[string]any{"sku": sku, "order_code": in.OrderCode, "available_after": res.AvailableAfter, "recommended_meters": 400},
						DedupeKey: "low-stock:" + in.OrderID + ":" + sku,
					})
					notifyManager(runCtx, in.TenantID, SupervisorEvent{
						Kind:   "low_stock",
						SKU:    sku,
						Meters: 400,
						Detail: detail,
						Key:    "order:" + in.OrderID + ":" + sku,
					})
				}
				break
			}
			// Agent-first shortfall triage: let ProcurementAgent inspect stock + in-flight POs
			// before interrupting the owner.
			stockQuestion := fmt.Sprintf("Order %s needs %.2f m of %s, but only %.2f m is in stock (short by %.2f m). Restock from supplier or reject?",
				in.OrderCode, neededMeters, sku, res.AvailableAfter, res.ShortBy)
			if workflow.GetVersion(ctx, "order-autonomous-procurement-v3", workflow.DefaultVersion, 1) >= 1 {
				pctx := workflow.WithChildOptions(runCtx, workflow.ChildWorkflowOptions{
					WorkflowID: fmt.Sprintf("agent:%s:procurement:short:%s:%d", in.TenantID, in.OrderID, restockRound),
				})
				var procRes AgentMissionResult
				if perr := workflow.ExecuteChildWorkflow(pctx, AutonomousAgentWorkflow, AgentMissionInput{
					TenantID:  in.TenantID,
					AgentName: domain.AgentProcurement,
					Goal: fmt.Sprintf("Order %s needs %.2f m of %s (only %.2f m free, short %.2f m). Inspect get_fabric_stock and list_purchase_orders; raise an in-policy PO if none is already in transit, and report ETA/cost.",
						in.OrderCode, neededMeters, sku, res.AvailableAfter, res.ShortBy),
					SenderRole: "system",
					ThreadID:   "order:" + in.OrderCode,
					TaintLevel: policy.TaintTrusted,
				}).Get(runCtx, &procRes); perr == nil && procRes.FinalAnswer != "" {
					stockQuestion = fmt.Sprintf("%s [ProcurementAgent: %s]", stockQuestion, procRes.FinalAnswer)
				}
			}
			// Warehouse shortfall: ask owner whether to trigger immediate restock or decline.
			d, err := askOwner(runCtx, in.Policy, activities.EscalateInput{
				TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "stock_short",
				Question:  stockQuestion,
				Options:   []string{domain.DecisionRestock, domain.DecisionReject},
				Context:   res,
				DedupeKey: fmt.Sprintf("stock-short:%s:%d", in.OrderID, restockRound),
			}, &st.WaitingOn)
			if err != nil {
				if isCancelled() {
					return handleCancel()
				}
				// DDQ Finding #11: unknown fabric SKU must reject cleanly instead of
				// hanging/failing in PENDING_APPROVAL.
				var appErr *temporal.ApplicationError
				if temporal.IsApplicationError(err) && errors.As(err, &appErr) && appErr.Type() == "UnknownSKU" {
					_ = status(domain.OrderRejected, "", domain.AgentFabric,
						fmt.Sprintf("Rejected order %s: unknown fabric SKU %q.", in.OrderCode, sku),
						"unknown-sku:"+in.OrderID)
					return OrderResult{Status: domain.OrderRejected}, nil
				}
				return OrderResult{}, err
			}
			if d.Decision != domain.DecisionRestock {
				err := status(domain.OrderRejected, "", domain.AgentFabric, "Rejected order "+in.OrderCode+" due to fabric stock shortfall.", "rejected-stock:"+in.OrderID)
				return OrderResult{Status: domain.OrderRejected}, err
			}
			var availAfter float64
			if err := workflow.ExecuteActivity(runCtx, acts.RestockFabric, activities.StockInput{
				TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
				SKU: sku, Meters: math.Ceil(res.ShortBy) + 200,
				IdempotencyKey: fmt.Sprintf("restock:%s:%d", in.OrderID, restockRound),
			}).Get(runCtx, &availAfter); err != nil {
				if isCancelled() {
					return handleCancel()
				}
				return OrderResult{}, err
			}
			st.add(ctx, domain.AgentFabric, "Restocked %s (warehouse now %.2f m)", sku, availAfter)
		}
	}

	if isCancelled() {
		return handleCancel()
	}

	// 4. Run every stage of THIS factory's pipeline. Stages fan out to lots in parallel.
	pieces := in.Quantity
	for i, stage := range in.Policy.Stages {
		if err := status(domain.OrderInProgress, stage.Name, domain.AgentOrder,
			fmt.Sprintf("Stage %d/%d: %s — %d pcs.", i+1, len(in.Policy.Stages), stage.Name, pieces),
			"stage:"+in.OrderID+":"+stage.Name); err != nil {
			if isCancelled() {
				return handleCancel()
			}
			compensateStock("stage setup failed")
			return OrderResult{}, err
		}
		var lots []domain.LotAssignment
		if err := workflow.ExecuteActivity(runCtx, acts.PlanStage, activities.PlanStageInput{
			TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode, Stage: stage, PiecesIn: pieces,
			SLADueAt: workflow.Now(ctx).Add(in.Policy.Days(stage.SLADays)),
		}).Get(runCtx, &lots); err != nil {
			if isCancelled() {
				return handleCancel()
			}
			compensateStock("stage planning failed")
			return OrderResult{}, err
		}

		// Once Stage 1 lots are issued, reserved warehouse fabric enters production.
		if i == 0 && stockReserved && !stockConsumed {
			if err := workflow.ExecuteActivity(runCtx, acts.ConsumeStock, activities.StockInput{
				TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
				SKU: sku, Meters: neededMeters, IdempotencyKey: "consume:" + in.OrderID,
			}).Get(runCtx, nil); err != nil {
				if isCancelled() {
					return handleCancel()
				}
				compensateStock("stock consume failed")
				return OrderResult{}, err
			}
			stockConsumed, st.StockReserved = true, false
		}

		futures := make([]workflow.ChildWorkflowFuture, len(lots))
		for j, lot := range lots {
			cctx := workflow.WithChildOptions(runCtx, workflow.ChildWorkflowOptions{WorkflowID: lot.WorkflowID})
			futures[j] = workflow.ExecuteChildWorkflow(cctx, LotWorkflow, LotInput{
				LotContext: activities.LotContext{TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
					ItemName: in.ItemName, Stage: stage, Lot: lot, Policy: in.Policy},
				UnitPricePaise: in.UnitPricePaise,
			})
		}
		sr := StageResult{Stage: stage.Name, PiecesIn: pieces}
		for _, f := range futures {
			var r LotResult
			if err := f.Get(runCtx, &r); err != nil {
				if isCancelled() {
					return handleCancel()
				}
				return OrderResult{}, err
			}
			sr.Lots = append(sr.Lots, r)
			sr.PiecesOut += r.PiecesOut
			sr.PaidPaise += r.PaidPaise
		}
		st.Stages = append(st.Stages, sr)
		st.add(ctx, domain.AgentOrder, "%s done: %d → %d pcs, paid %s", stage.Name, sr.PiecesIn, sr.PiecesOut, domain.Rupees(sr.PaidPaise))
		pieces = sr.PiecesOut
		st.Pieces = pieces
		if pieces == 0 {
			_ = status(domain.OrderRejected, stage.Name, domain.AgentOrder,
				"Order "+in.OrderCode+" failed: zero pieces survived stage "+stage.Name+".", "zero-pieces:"+in.OrderID)
			return OrderResult{Status: domain.OrderRejected}, temporal.NewNonRetryableApplicationError(
				"no pieces survived stage "+stage.Name, "NothingLeft", nil)
		}
	}

	// 5. Dispatch agent: QC gate, ship, wait for delivery, invoice.
	// Once dispatch begins, cancellation is blocked so shipped goods are still invoiced.
	dispatched = true
	st.Stage = "dispatch"
	var dr DispatchResult
	dctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "dispatch:" + in.OrderID})
	if err := workflow.ExecuteChildWorkflow(dctx, DispatchWorkflow, DispatchInput{
		TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode, ItemName: in.ItemName,
		BuyerName: in.BuyerName, BuyerPhone: in.BuyerPhone, Ordered: in.Quantity, Ready: pieces,
		UnitPricePaise: in.UnitPricePaise, Policy: in.Policy,
	}).Get(ctx, &dr); err != nil {
		return OrderResult{}, err
	}
	if dr.Status != domain.OrderDelivered {
		st.Status = dr.Status
		_ = workflow.ExecuteActivity(ctx, acts.SetOrderStatus, activities.StatusInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Status: dr.Status, Stage: "hold",
			Agent: domain.AgentDispatch, Message: "Order " + in.OrderCode + " held at QC before dispatch.",
			DedupeKey: "hold-status:" + in.OrderID,
		}).Get(ctx, nil)
		return OrderResult{Status: dr.Status, Pieces: pieces}, nil
	}

	// 6. Accounts agent: close the books from the ledger.
	var pnl ledger.PnL
	if err := workflow.ExecuteActivity(ctx, acts.CloseOrder, activities.CloseOrderInput{
		TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode, FabricCostPaise: as.FabricCostPaise,
	}).Get(ctx, &pnl); err != nil {
		return OrderResult{}, err
	}
	st.Status, st.Stage = domain.OrderDelivered, "closed"
	st.add(ctx, domain.AgentAccounts, "Closed. You keep %s", domain.Rupees(pnl.ProfitPaise))
	if workflow.GetVersion(ctx, "order-bus-delivered", workflow.DefaultVersion, 1) >= 1 {
		summary := fmt.Sprintf("Order %s delivered to %s (%d pcs). Profit %s.", in.OrderCode, in.BuyerName, dr.Pieces, domain.Rupees(pnl.ProfitPaise))
		publishContext(ctx, activities.PublishContextInput{
			TenantID:    in.TenantID,
			Scope:       "order:" + in.OrderCode,
			Key:         "order_delivered",
			AuthorAgent: domain.AgentAccounts,
			Severity:    "INFO",
			Summary:     summary,
			Data:        map[string]any{"order_code": in.OrderCode, "buyer": in.BuyerName, "pieces": dr.Pieces, "profit_paise": pnl.ProfitPaise},
		})
		postAgentMsg(ctx, activities.AgentMessageInput{
			TenantID:  in.TenantID,
			ThreadID:  "order:" + in.OrderCode,
			FromAgent: domain.AgentAccounts,
			ToAgent:   domain.AgentSupervisor,
			Topic:     "order_delivered",
			Body:      summary,
			Payload:   map[string]any{"order_code": in.OrderCode, "buyer": in.BuyerName, "pieces": dr.Pieces, "profit_paise": pnl.ProfitPaise},
			DedupeKey: "order-delivered:" + in.OrderID,
		})
		notifyManager(ctx, in.TenantID, SupervisorEvent{
			Kind:   "order_delivered",
			Entity: in.BuyerName,
			Detail: summary,
			Key:    "order-delivered:" + in.OrderID,
		})
	}
	return OrderResult{Status: domain.OrderDelivered, Pieces: dr.Pieces, PnL: pnl}, nil
}
