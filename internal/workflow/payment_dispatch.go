package workflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/bank"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// Payment outcomes.
const (
	PaymentPaid      = "PAID"
	PaymentRejected  = "REJECTED"
	PaymentDuplicate = "BLOCKED_DUPLICATE"
)

// PaymentInput starts the Finance agent.
type PaymentInput struct {
	Request activities.PaymentRequest `json:"request"`
	Policy  domain.Policy             `json:"policy"`
}

// PaymentResult is the Finance agent's receipt.
type PaymentResult struct {
	Status    string `json:"status"`
	PaidPaise int64  `json:"paid_paise"`
	BankRef   string `json:"bank_ref,omitempty"`
	Replayed  bool   `json:"replayed"`
}

// PaymentWorkflow is the Finance agent. Exactly-once payouts come from three layers:
//  1. Intent is written to Postgres BEFORE money moves (ReservePayment).
//  2. UNIQUE (tenant, lot, stage) makes a second payout for the same lot impossible.
//  3. The same idempotency key goes to the bank on every retry, so a crash after
//     the transfer but before MarkPaid can never move money twice.
func PaymentWorkflow(ctx workflow.Context, in PaymentInput) (PaymentResult, error) {
	ctx = withTenantPriority(withActivityDefaults(ctx), in.Request.TenantID, 1)
	req := in.Request
	// Policy: system-computed payouts are autonomous up to the limit.
	// Unsolicited bills ALWAYS need the owner.
	req.NeedsApproval = req.AmountPaise > in.Policy.AutoPayLimitPaise || req.Source == "vendor_bill"

	var rr activities.ReserveResult
	if err := workflow.ExecuteActivity(ctx, acts.ReservePayment, req).Get(ctx, &rr); err != nil {
		return PaymentResult{}, err
	}

	switch rr.Outcome {
	case ledger.ReserveDuplicate:
		detail := fmt.Sprintf("Duplicate bill blocked: %s billed %s for lot %s (challan %s), but that lot is already settled for %s",
			req.KarigarName, domain.Rupees(req.AmountPaise), req.LotCode, orDash(req.ChallanNo), domain.Rupees(rr.ExistingAmount))
		if rr.BankRef != "" {
			detail += " (UTR " + rr.BankRef + ")"
		}
		detail += ". Nothing paid."
		dupKey := fmt.Sprintf("dup:%s:%s:%d", req.LotID, req.ChallanNo, req.AmountPaise)
		err := workflow.ExecuteActivity(ctx, acts.RecordFinding, activities.FindingInput{
			TenantID: req.TenantID, OrderID: req.OrderID, LotID: req.LotID, Agent: domain.AgentFinance,
			Kind: domain.FindingDuplicateBill, AmountPaise: req.AmountPaise, Detail: detail, DedupeKey: dupKey,
		}).Get(ctx, nil)
		if err == nil && workflow.GetVersion(ctx, "payment-bus-comms", workflow.DefaultVersion, 1) >= 1 {
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    req.TenantID,
				Scope:       "vendor:" + req.KarigarName,
				Key:         "vendor_risk",
				AuthorAgent: domain.AgentFinance,
				Severity:    "CRITICAL",
				Summary:     detail,
				Data:        map[string]any{"vendor": req.KarigarName, "lot_code": req.LotCode, "amount_paise": req.AmountPaise, "challan": req.ChallanNo},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  req.TenantID,
				ThreadID:  "dup-bill:" + req.LotCode,
				FromAgent: domain.AgentFinance,
				ToAgent:   domain.AgentSupervisor,
				Topic:     "duplicate_bill",
				Body:      detail,
				Payload:   map[string]any{"vendor": req.KarigarName, "lot_code": req.LotCode, "amount_paise": req.AmountPaise, "challan": req.ChallanNo},
				DedupeKey: "dup-bill:" + req.IdempotencyKey,
			})
			notifyManager(ctx, req.TenantID, SupervisorEvent{
				Kind:   "duplicate_bill",
				Entity: req.KarigarName,
				Detail: detail,
				Key:    "dup-bill:" + req.IdempotencyKey,
			})
		}
		return PaymentResult{Status: PaymentDuplicate}, err
	case ledger.ReserveResumed:
		switch rr.Status {
		case ledger.PayPaid:
			return PaymentResult{Status: PaymentPaid, PaidPaise: rr.ExistingAmount, BankRef: rr.BankRef}, nil
		case ledger.PayRejected:
			return PaymentResult{Status: PaymentRejected}, nil
		}
	}

	if rr.Status == ledger.PayNeedsApproval {
		why := fmt.Sprintf("above your auto-pay limit of %s", domain.Rupees(in.Policy.AutoPayLimitPaise))
		if req.Source == "vendor_bill" {
			why = "it's a bill Kedon didn't compute itself"
		}
		d, err := askOwner(ctx, in.Policy, activities.EscalateInput{
			TenantID: req.TenantID, OrderID: req.OrderID, Agent: domain.AgentFinance, Kind: "payment_approval",
			Question: fmt.Sprintf("Pay %s %s for lot %s (%s)? Asking because %s.",
				req.KarigarName, domain.Rupees(req.AmountPaise), req.LotCode, req.Stage, why),
			Options:   []string{domain.DecisionApprove, domain.DecisionReject},
			DedupeKey: "pay-approval:" + rr.PaymentID,
		}, nil)
		if err != nil {
			return PaymentResult{}, err
		}
		next, msg := ledger.PayPending, "Owner approved payout of "+domain.Rupees(req.AmountPaise)+" to "+req.KarigarName+"."
		if d.Decision != domain.DecisionApprove {
			next, msg = ledger.PayRejected, "Owner rejected payout of "+domain.Rupees(req.AmountPaise)+" to "+req.KarigarName+"."
		}
		if err := workflow.ExecuteActivity(ctx, acts.SetPaymentStatus, activities.PaymentStatusInput{
			TenantID: req.TenantID, OrderID: req.OrderID, PaymentID: rr.PaymentID, Status: next, Message: msg,
		}).Get(ctx, nil); err != nil {
			return PaymentResult{}, err
		}
		if next == ledger.PayRejected {
			return PaymentResult{Status: PaymentRejected}, nil
		}
	}

	// DDQ Finding #1: run bank transfer + MarkPaid in a disconnected context so
	// cancelling the parent order mid-payout can NEVER orphan a settled bank
	// transfer as PENDING in PostgreSQL.
	discCtx, _ := workflow.NewDisconnectedContext(ctx)
	var tr bank.TransferResult
	if err := workflow.ExecuteActivity(withMoneyOptions(discCtx, req.TenantID), acts.ExecuteTransfer, activities.TransferInput{
		TenantID: req.TenantID, PaymentID: rr.PaymentID, IdempotencyKey: req.IdempotencyKey,
		Beneficiary: req.KarigarName, AmountPaise: req.AmountPaise,
		Narration: fmt.Sprintf("Kedon %s %s", req.LotCode, req.Stage),
	}).Get(discCtx, &tr); err != nil {
		return PaymentResult{}, err
	}
	if err := workflow.ExecuteActivity(withTenantPriority(withActivityDefaults(discCtx), req.TenantID, 1), acts.MarkPaid, activities.MarkPaidInput{
		Request: req, PaymentID: rr.PaymentID, BankRef: tr.BankRef, Replayed: tr.Replayed,
	}).Get(discCtx, nil); err != nil {
		return PaymentResult{}, err
	}
	return PaymentResult{Status: PaymentPaid, PaidPaise: req.AmountPaise, BankRef: tr.BankRef, Replayed: tr.Replayed}, nil
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

// DispatchInput starts the Dispatch agent.
type DispatchInput struct {
	TenantID       string        `json:"tenant_id"`
	OrderID        string        `json:"order_id"`
	OrderCode      string        `json:"order_code"`
	ItemName       string        `json:"item_name"`
	BuyerName      string        `json:"buyer_name"`
	BuyerPhone     string        `json:"buyer_phone"`
	Ordered        int           `json:"ordered"`
	Ready          int           `json:"ready"`
	UnitPricePaise int64         `json:"unit_price_paise"`
	Policy         domain.Policy `json:"policy"`
}

// DispatchResult is the Dispatch agent's report.
type DispatchResult struct {
	Status       string `json:"status"`
	Pieces       int    `json:"pieces"`
	InvoicePaise int64  `json:"invoice_paise"`
}

// DispatchWorkflow is the Dispatch agent: QC gate → ship → wait for proof of
// delivery (chasing the carrier) → invoice the buyer.
func DispatchWorkflow(ctx workflow.Context, in DispatchInput) (DispatchResult, error) {
	ctx = withTenantPriority(withActivityDefaults(ctx), in.TenantID, 3)
	short := domain.ShipShortfallPct(in.Ordered, in.Ready)
	if short > in.Policy.MaxShipShortfallPct {
		d, err := askOwner(ctx, in.Policy, activities.EscalateInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentDispatch, Kind: "ship_short",
			Question: fmt.Sprintf("Order %s: only %d of %d %s are ready (%.1f%% short; your limit is %.1f%%). Ship to %s now?",
				in.OrderCode, in.Ready, in.Ordered, in.ItemName, short, in.Policy.MaxShipShortfallPct, in.BuyerName),
			Options:   []string{domain.DecisionShip, domain.DecisionHold},
			DedupeKey: "ship-short:" + in.OrderID,
		}, nil)
		if err != nil {
			return DispatchResult{}, err
		}
		if d.Decision != domain.DecisionShip {
			note(ctx, in.TenantID, in.OrderID, domain.AgentDispatch, "held", "Owner put order "+in.OrderCode+" on hold before dispatch.", "held:"+in.OrderID)
			return DispatchResult{Status: domain.OrderQCPassed, Pieces: in.Ready}, nil
		}
	}
	if err := workflow.ExecuteActivity(ctx, acts.SetOrderStatus, activities.StatusInput{
		TenantID: in.TenantID, OrderID: in.OrderID, Status: domain.OrderQCPassed, Stage: "qc", Agent: domain.AgentDispatch,
		Message:   fmt.Sprintf("QC gate passed: %d of %d pcs ready (%.1f%% short, within policy or owner-approved).", in.Ready, in.Ordered, short),
		DedupeKey: "qc:" + in.OrderID,
	}).Get(ctx, nil); err != nil {
		return DispatchResult{}, err
	}
	ship := activities.ShipInput{TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode, ItemName: in.ItemName,
		BuyerName: in.BuyerName, BuyerPhone: in.BuyerPhone, Pieces: in.Ready}
	var sh ledger.Shipment
	if err := workflow.ExecuteActivity(ctx, acts.BookShipment, ship).Get(ctx, &sh); err != nil {
		return DispatchResult{}, err
	}

	ch := workflow.GetSignalChannel(ctx, SignalDelivery)
	var conf domain.DeliveryConfirmation
	wait := in.Policy.Days(in.Policy.TransitDays)
	const maxCarrierChases = 10
	for chase := 1; ; chase++ {
		got := false
		conf = domain.DeliveryConfirmation{} // fresh zero value each loop so omitempty bools never bleed across signals
		timerCtx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &conf); got = true })
		sel.AddFuture(workflow.NewTimer(timerCtx, wait), func(workflow.Future) {})
		sel.Select(ctx)
		cancel()
		// Critical: abort cleanly on workflow cancellation instead of infinite spin.
		if ctx.Err() != nil {
			return DispatchResult{}, ctx.Err()
		}
		if got {
			// DDQ Finding #4: unknown/unverified sender confirming delivery must be
			// verified by the factory owner before raising a buyer invoice.
			if conf.UnverifiedSender {
				d, err := askOwner(ctx, in.Policy, activities.EscalateInput{
					TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentDispatch, Kind: "unverified_delivery",
					Question: fmt.Sprintf("Unverified sender %q claimed delivery of order %s (%s, buyer phone %s): %q. Confirm delivery and raise invoice?",
						orDash(conf.Sender), in.OrderCode, in.BuyerName, orDash(in.BuyerPhone), conf.Proof),
					Options:   []string{domain.DecisionConfirm, domain.DecisionReject},
					DedupeKey: "unverified-del:" + in.OrderID + ":" + conf.IdempotencyKey,
				}, nil)
				if err != nil {
					return DispatchResult{}, err
				}
				if d.Decision != domain.DecisionConfirm {
					note(ctx, in.TenantID, in.OrderID, domain.AgentDispatch, "delivery_rejected",
						fmt.Sprintf("Owner rejected unverified delivery claim from %q for order %s.", orDash(conf.Sender), in.OrderCode),
						"del-rej:"+in.OrderID+":"+conf.IdempotencyKey)
					continue
				}
			}
			break
		}
		if chase <= maxCarrierChases {
			note(ctx, in.TenantID, in.OrderID, domain.AgentDispatch, "chased",
				fmt.Sprintf("No proof of delivery yet for %s (%s). Pinged %s, check %d.", in.OrderCode, sh.TrackingRef, sh.Carrier, chase),
				fmt.Sprintf("carrier-chase:%s:%d", in.OrderID, chase))
		}
		wait = maxDur(in.Policy.Day(), time.Second)
	}

	if err := workflow.ExecuteActivity(ctx, acts.ConfirmDelivery, activities.ConfirmDeliveryInput{
		ShipInput: ship, UnitPricePaise: in.UnitPricePaise, ReceivedBy: conf.ReceivedBy, Proof: conf.Proof,
	}).Get(ctx, nil); err != nil {
		return DispatchResult{}, err
	}
	return DispatchResult{Status: domain.OrderDelivered, Pieces: in.Ready, InvoicePaise: int64(in.Ready) * in.UnitPricePaise}, nil
}

func maxDur(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
