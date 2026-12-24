package activities

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/bank"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
	"github.com/AryaMajumder38/kedon-agent/internal/tools"
)

// Chaos injects real failures for demos. It is how we PROVE crash safety.
type Chaos struct {
	// CrashAfterTransfer kills the worker process right after the bank moved
	// money and before the ledger records it — the worst possible moment.
	CrashAfterTransfer bool
	crashed            atomic.Bool
}

// Activities is the fleet's hands.
type Activities struct {
	Store     *ledger.Store
	Bank      bank.Gateway
	Extractor llm.Extractor
	Agents    *agent.FactoryAgents
	Reasoner  agent.TurnReasoner
	ToolExec  *tools.Executor
	Chaos     *Chaos
}

func nonRetryable(err error, kind string) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), kind, err)
}

// ---------------------------------------------------------------- Order agent

// AssessOrder prices and schedules an order, deterministically.
func (a *Activities) AssessOrder(ctx context.Context, in AssessInput) (domain.Assessment, error) {
	o := in.Order
	as := domain.AssessOrder(o.Policy, o.Quantity, o.UnitPricePaise, in.Now, o.DueDate)
	verdict := "Can take it"
	if !as.AutoAccept {
		verdict = "Needs your call"
	}
	msg := fmt.Sprintf("%s: %d %s for %s — value %s, cost %s, you keep %s (%.1f%%). Needs %d days, %d available.",
		verdict, o.Quantity, o.ItemName, o.BuyerName, domain.Rupees(as.OrderValuePaise), domain.Rupees(as.PlannedCostPaise),
		domain.Rupees(as.MarginPaise), as.MarginPct, as.DaysNeeded, as.DaysAvailable)
	err := a.Store.SaveAssessment(ctx, o.TenantID, o.OrderID, as, ledger.Event{
		TenantID: o.TenantID, OrderID: o.OrderID, Agent: domain.AgentSales, Kind: "assessed",
		Message: msg, Data: as, DedupeKey: "assess:" + o.OrderID,
	})
	return as, err
}

// SetOrderStatus moves the order and records why.
func (a *Activities) SetOrderStatus(ctx context.Context, in StatusInput) error {
	return a.Store.SetOrderStatus(ctx, in.TenantID, in.OrderID, in.Status, in.Stage, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: in.Agent, Kind: "status",
		Message: in.Message, DedupeKey: in.DedupeKey,
	})
}

// CancelOpenLotsInput marks still-open lots SHORT_CLOSED when their parent order cancels.
type CancelOpenLotsInput struct {
	TenantID string `json:"tenant_id"`
	OrderID  string `json:"order_id"`
	Reason   string `json:"reason"`
}

// CancelOpenLots prevents mid-production order cancellation from leaving lots stuck ISSUED.
func (a *Activities) CancelOpenLots(ctx context.Context, in CancelOpenLotsInput) (int, error) {
	if a.Store == nil {
		return 0, nil
	}
	return a.Store.CancelOpenLots(ctx, in.TenantID, in.OrderID, in.Reason)
}

// Escalate parks a question in the owner's inbox and WhatsApps them.
func (a *Activities) Escalate(ctx context.Context, in EscalateInput) (string, error) {
	t, err := a.Store.GetTenant(ctx, in.TenantID)
	if err != nil {
		return "", err
	}
	return a.Store.OpenEscalation(ctx, ledger.NewEscalation{
		TenantID: in.TenantID, OrderID: in.OrderID, WorkflowID: in.WorkflowID, Agent: in.Agent, Kind: in.Kind,
		Question: in.Question, Options: in.Options, Context: in.Context, DedupeKey: in.DedupeKey,
	}, ledger.Message{TenantID: in.TenantID, OrderID: in.OrderID, Name: t.OwnerName, Phone: t.OwnerPhone,
		Body: fmt.Sprintf("%s ji, Kedon needs one tap from you: %s [%s]", t.OwnerName, in.Question, strings.Join(in.Options, " / "))})
}

// CancelEscalation marks an open escalation as superseded when its waiting
// workflow is cancelled (e.g., a late karigar delivered the fabric before the
// owner needed to tap). Already-resolved escalations are a clean no-op.
func (a *Activities) CancelEscalation(ctx context.Context, in CancelEscalationInput) error {
	if in.EscalationID == "" {
		return nil
	}
	reason := in.Reason
	if reason == "" {
		reason = "superseded by live workflow update"
	}
	err := a.Store.ResolveEscalation(ctx, in.TenantID, in.EscalationID, "superseded", reason)
	if errors.Is(err, ledger.ErrAlreadyResolved) {
		return nil
	}
	return err
}

// Note records an agent decision and optionally sends a message.
func (a *Activities) Note(ctx context.Context, in NoteInput) error {
	if err := a.Store.RecordEvent(ctx, ledger.Event{TenantID: in.TenantID, OrderID: in.OrderID, Agent: in.Agent,
		Kind: in.Kind, Message: in.Message, DedupeKey: in.DedupeKey}); err != nil {
		return err
	}
	if in.Body == "" {
		return nil
	}
	return a.Store.SendMessage(ctx, ledger.Message{TenantID: in.TenantID, OrderID: in.OrderID, Name: in.ToName,
		Phone: in.ToPhone, Body: in.Body, DedupeKey: "msg:" + in.DedupeKey})
}

// --------------------------------------------------------------- People agent

// PlanStage picks karigars for a stage and creates their lots.
func (a *Activities) PlanStage(ctx context.Context, in PlanStageInput) ([]domain.LotAssignment, error) {
	cands, err := a.Store.ListCandidates(ctx, in.TenantID, in.Stage.Role)
	if err != nil {
		return nil, err
	}
	plans, err := domain.AssignWork(cands, in.PiecesIn, in.Stage.UnitsPerPiece, in.Stage.MaxLots)
	if errors.Is(err, domain.ErrNoKarigar) {
		return nil, nonRetryable(fmt.Errorf("no %s available for %s", in.Stage.Role, in.Stage.Name), "NoKarigar")
	}
	if err != nil {
		return nil, nonRetryable(err, "BadPlan")
	}
	var names []string
	for _, p := range plans {
		names = append(names, fmt.Sprintf("%s (%s)", p.Name, domain.FormatUnits(p.Units, in.Stage.Unit)))
	}
	skipped := ""
	if len(cands) > len(plans) {
		skipped = fmt.Sprintf(" Passed over %d others on quality/load.", len(cands)-len(plans))
	}
	return a.Store.UpsertLots(ctx, in.TenantID, in.OrderID, in.Stage, plans, in.SLADueAt, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentPeople, Kind: "assigned",
		Message:   fmt.Sprintf("%s: %d pcs → %s.%s", titleCase(in.Stage.Name), in.PiecesIn, strings.Join(names, ", "), skipped),
		DedupeKey: "plan:" + in.OrderID + ":" + in.Stage.Name,
	})
}

// ----------------------------------------------------------- Work-order agent

// IssueLot writes the ISSUE movement and tells the karigar.
func (a *Activities) IssueLot(ctx context.Context, in LotContext) error {
	l, s := in.Lot, in.Stage
	qty := domain.FormatUnits(l.Units, s.Unit)
	what := fmt.Sprintf("%d %s", l.PiecesIn, in.ItemName)
	if s.Unit == domain.UnitMeters {
		what = qty + " fabric"
	}
	_, err := a.Store.RecordMovements(ctx, []ledger.Movement{{
		TenantID: in.TenantID, OrderID: in.OrderID, LotID: l.LotID, KarigarID: l.KarigarID, Direction: domain.MoveIssue,
		Unit: s.Unit, Quantity: l.Units, ChallanNo: "OUT-" + l.LotCode, Source: "agent", Confidence: 1,
		IdempotencyKey: "issue:" + l.LotID,
	}}, &ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentWork, Kind: "issued",
		Message:   fmt.Sprintf("Lot %s: %s to %s for %s, due in %d days.", l.LotCode, what, l.KarigarName, s.Name, s.SLADays),
		DedupeKey: "issued:" + l.LotID,
	}, &ledger.Message{
		TenantID: in.TenantID, OrderID: in.OrderID, Name: l.KarigarName, Phone: l.KarigarPhone,
		Body: fmt.Sprintf("%s ji, lot %s: %s for %s (order %s). Please return in %d days. Reply here when done.",
			l.KarigarName, l.LotCode, what, s.Name, in.OrderCode, s.SLADays),
		DedupeKey: "issue-msg:" + l.LotID,
	})
	return err
}

// ChaseKarigar sends a reminder for a late lot (uses Comms Agent if configured).
func (a *Activities) ChaseKarigar(ctx context.Context, in ChaseInput) error {
	l := in.Lot
	body := fmt.Sprintf("%s ji, lot %s (%s) is past due. When will it come back? Reminder %d.",
		l.KarigarName, l.LotCode, domain.FormatUnits(l.Units, in.Stage.Unit), in.ChaseNo)
	if a.Agents != nil {
		draft, err := a.Agents.DraftChaseMessage(ctx, agent.CommsRequest{
			TenantID:      in.TenantID,
			EntityType:    "karigar",
			RecipientName: l.KarigarName,
			ChaseNo:       in.ChaseNo,
			Context:       fmt.Sprintf("lot %s (%s, %s for order %s) is past due", l.LotCode, domain.FormatUnits(l.Units, in.Stage.Unit), in.Stage.Name, in.OrderCode),
		})
		if err == nil && draft.Body != "" {
			body = draft.Body
		}
	}
	return a.Store.MarkLotLate(ctx, in.TenantID, l.LotID, in.ChaseNo, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentWork, Kind: "chased",
		Message:   fmt.Sprintf("Lot %s with %s is late. Sent reminder %d of %d.", l.LotCode, l.KarigarName, in.ChaseNo, in.Policy.MaxChases),
		DedupeKey: fmt.Sprintf("chase:%s:%d", l.LotID, in.ChaseNo),
	}, ledger.Message{
		TenantID: in.TenantID, OrderID: in.OrderID, Name: l.KarigarName, Phone: l.KarigarPhone,
		Body:      body,
		DedupeKey: fmt.Sprintf("chase-msg:%s:%d", l.LotID, in.ChaseNo),
	})
}

// RecordReturn appends RETURN/REJECT movements and returns the ledger balance.
func (a *Activities) RecordReturn(ctx context.Context, in RecordReturnInput) (Balance, error) {
	l, r, u := in.Lot, in.Return, in.Stage.Unit
	base := ledger.Movement{TenantID: in.TenantID, OrderID: in.OrderID, LotID: l.LotID, KarigarID: l.KarigarID,
		Unit: u, ChallanNo: r.ChallanNo, Source: r.Source, Confidence: r.Confidence}
	ret, rej := base, base
	ret.Direction, ret.Quantity, ret.IdempotencyKey = domain.MoveReturn, r.ReturnedUnits, r.IdempotencyKey+":ret"
	rej.Direction, rej.Quantity, rej.IdempotencyKey = domain.MoveReject, r.RejectedUnits, r.IdempotencyKey+":rej"

	msg := fmt.Sprintf("Lot %s: %s returned %s", l.LotCode, l.KarigarName, domain.FormatUnits(r.ReturnedUnits, u))
	if r.RejectedUnits > 0 {
		msg += fmt.Sprintf(", %s rejected", domain.FormatUnits(r.RejectedUnits, u))
	}
	msg += fmt.Sprintf(" (via %s, confidence %.0f%%).", r.Source, r.Confidence*100)
	n, err := a.Store.RecordMovements(ctx, []ledger.Movement{ret, rej}, &ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "returned",
		Message: msg, Data: r, DedupeKey: "return:" + r.IdempotencyKey,
	}, nil)
	if err != nil {
		return Balance{}, err
	}
	b := Balance{New: n > 0}
	b.Issued, b.Returned, b.Rejected, err = a.Store.LotBalance(ctx, in.TenantID, l.LotID)
	return b, err
}

// CloseLot finalises the lot and records leaks found by reconciliation.
func (a *Activities) CloseLot(ctx context.Context, in CloseLotInput) error {
	l, r, u := in.Lot, in.Recon, in.Stage.Unit
	var findings []ledger.Finding
	if in.ShortValuePaise > 0 {
		findings = append(findings, ledger.Finding{TenantID: in.TenantID, OrderID: in.OrderID, LotID: l.LotID,
			Kind: domain.FindingShortReturn, AmountPaise: in.ShortValuePaise,
			Detail: fmt.Sprintf("Lot %s: %s never came back from %s (beyond %.1f%% allowance). Not paid; flagged for recovery.",
				l.LotCode, domain.FormatUnits(r.ShortUnits, u), l.KarigarName, in.Stage.TolerancePct),
			DedupeKey: "short:" + l.LotID})
	}
	if in.RejectedValuePaise > 0 {
		findings = append(findings, ledger.Finding{TenantID: in.TenantID, OrderID: in.OrderID, LotID: l.LotID,
			Kind: domain.FindingRejectedWork, AmountPaise: in.RejectedValuePaise,
			Detail: fmt.Sprintf("Lot %s: %s rejected from %s. Job-work for rejects not paid.",
				l.LotCode, domain.FormatUnits(r.Rejected, u), l.KarigarName),
			DedupeKey: "reject:" + l.LotID})
	}
	msg := fmt.Sprintf("Lot %s closed: issued %s, back %s, rejected %s, missing %s (allowed %s). %d pcs move on.",
		l.LotCode, domain.FormatUnits(r.Issued, u), domain.FormatUnits(r.Returned, u), domain.FormatUnits(r.Rejected, u),
		domain.FormatUnits(r.Missing, u), domain.FormatUnits(r.Allowed, u), in.PiecesOut)
	return a.Store.CloseLot(ctx, in.TenantID, l.LotID, l.KarigarID, in.Status, in.PiecesOut, r.Rejected > 0,
		ledger.Event{TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFabric, Kind: "reconciled",
			Message: msg, Data: r, DedupeKey: "close:" + l.LotID}, findings)
}

// -------------------------------------------------------------- Finance agent

// ReservePayment writes payment intent BEFORE any money moves.
func (a *Activities) ReservePayment(ctx context.Context, in PaymentRequest) (ReserveResult, error) {
	p, outcome, err := a.Store.ReservePayment(ctx, ledger.PaymentIntent{
		TenantID: in.TenantID, OrderID: in.OrderID, LotID: in.LotID, KarigarID: in.KarigarID, Stage: in.Stage,
		ChallanNo: in.ChallanNo, AmountPaise: in.AmountPaise, IdempotencyKey: in.IdempotencyKey, NeedsApproval: in.NeedsApproval,
	})
	if err != nil {
		return ReserveResult{}, err
	}
	return ReserveResult{PaymentID: p.ID, Outcome: outcome, Status: p.Status, ExistingAmount: p.AmountPaise,
		ExistingChallan: p.ChallanNo, BankRef: p.BankRef}, nil
}

// SetPaymentStatus records approval/rejection of a payout.
func (a *Activities) SetPaymentStatus(ctx context.Context, in PaymentStatusInput) error {
	return a.Store.SetPaymentStatus(ctx, in.TenantID, in.PaymentID, in.Status, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentFinance, Kind: "payment_" + strings.ToLower(in.Status),
		Message: in.Message, DedupeKey: "paystatus:" + in.PaymentID + ":" + in.Status,
	})
}

// ExecuteTransfer calls the bank with the payment's idempotency key.
func (a *Activities) ExecuteTransfer(ctx context.Context, in TransferInput) (bank.TransferResult, error) {
	info := activity.GetInfo(ctx)
	res, err := a.Bank.Transfer(ctx, bank.TransferRequest{IdempotencyKey: in.IdempotencyKey, Beneficiary: in.Beneficiary,
		AmountPaise: in.AmountPaise, Narration: in.Narration})
	if errors.Is(err, bank.ErrKeyReuse) {
		return res, nonRetryable(err, "KeyReuse")
	}
	if err != nil {
		return res, err
	}
	slog.Info("bank transfer", "key", in.IdempotencyKey, "amount", domain.Rupees(in.AmountPaise),
		"ref", res.BankRef, "replayed", res.Replayed, "attempt", info.Attempt)
	if a.Chaos != nil && a.Chaos.CrashAfterTransfer && !res.Replayed && a.Chaos.crashed.CompareAndSwap(false, true) {
		slog.Error("💥 CHAOS: killing worker AFTER bank moved money, BEFORE the ledger knows",
			"amount", domain.Rupees(in.AmountPaise), "ref", res.BankRef)
		time.Sleep(100 * time.Millisecond)
		os.Exit(137)
	}
	return res, nil
}

// MarkPaid closes the payment and thanks the karigar.
func (a *Activities) MarkPaid(ctx context.Context, in MarkPaidInput) error {
	r := in.Request
	msg := fmt.Sprintf("Paid %s %s for lot %s (%s). UTR %s.", r.KarigarName, domain.Rupees(r.AmountPaise), r.LotCode, r.Stage, in.BankRef)
	if in.Replayed {
		msg += " Recovered after a crash: bank confirmed the original transfer, no double payment."
	}
	return a.Store.MarkPaid(ctx, r.TenantID, in.PaymentID, in.BankRef, ledger.Event{
		TenantID: r.TenantID, OrderID: r.OrderID, Agent: domain.AgentFinance, Kind: "paid", Message: msg,
		Data: in, DedupeKey: "paid:" + in.PaymentID,
	}, ledger.Message{TenantID: r.TenantID, OrderID: r.OrderID, Name: r.KarigarName, Phone: r.KarigarPhone,
		Body:      fmt.Sprintf("%s ji, %s sent for lot %s. UTR %s. Thank you!", r.KarigarName, domain.Rupees(r.AmountPaise), r.LotCode, in.BankRef),
		DedupeKey: "paid-msg:" + in.PaymentID})
}

// RecordFinding stores a leak the fleet caught.
func (a *Activities) RecordFinding(ctx context.Context, in FindingInput) error {
	if err := a.Store.RecordFinding(ctx, ledger.Finding{TenantID: in.TenantID, OrderID: in.OrderID, LotID: in.LotID,
		Kind: in.Kind, AmountPaise: in.AmountPaise, Detail: in.Detail, DedupeKey: in.DedupeKey}); err != nil {
		return err
	}
	return a.Store.RecordEvent(ctx, ledger.Event{TenantID: in.TenantID, OrderID: in.OrderID, Agent: in.Agent,
		Kind: "leak_found", Message: in.Detail, DedupeKey: "finding:" + in.DedupeKey})
}

// ------------------------------------------------------------- Dispatch agent

// BookShipment books a carrier (mocked) and tells the buyer.
func (a *Activities) BookShipment(ctx context.Context, in ShipInput) (ledger.Shipment, error) {
	sum := sha1.Sum([]byte(in.OrderID))
	sh := ledger.Shipment{Carrier: "Delhivery", TrackingRef: "DLV" + strings.ToUpper(hex.EncodeToString(sum[:5])), Pieces: in.Pieces}
	return a.Store.BookShipment(ctx, in.TenantID, in.OrderID, sh, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentDispatch, Kind: "dispatched",
		Message:   fmt.Sprintf("Order %s: %d %s dispatched to %s via %s (%s).", in.OrderCode, in.Pieces, in.ItemName, in.BuyerName, sh.Carrier, sh.TrackingRef),
		DedupeKey: "dispatch:" + in.OrderID,
	}, ledger.Message{TenantID: in.TenantID, OrderID: in.OrderID, Name: in.BuyerName, Phone: in.BuyerPhone,
		Body: fmt.Sprintf("Hello %s, your %d %s (order %s) are on the way. %s AWB %s.",
			in.BuyerName, in.Pieces, in.ItemName, in.OrderCode, sh.Carrier, sh.TrackingRef),
		DedupeKey: "dispatch-msg:" + in.OrderID})
}

// ConfirmDelivery marks delivery and raises the buyer invoice.
func (a *Activities) ConfirmDelivery(ctx context.Context, in ConfirmDeliveryInput) error {
	amount := int64(in.Pieces) * in.UnitPricePaise
	inv := "INV-" + in.OrderCode
	return a.Store.ConfirmDelivery(ctx, in.TenantID, in.OrderID, in.ReceivedBy, in.Proof, inv, in.Pieces, amount,
		ledger.Event{TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentAccounts, Kind: "delivered",
			Message:   fmt.Sprintf("Order %s delivered to %s. Invoice %s raised for %s.", in.OrderCode, in.BuyerName, inv, domain.Rupees(amount)),
			DedupeKey: "delivered:" + in.OrderID},
		ledger.Message{TenantID: in.TenantID, OrderID: in.OrderID, Name: in.BuyerName, Phone: in.BuyerPhone,
			Body:      fmt.Sprintf("Thank you %s! Invoice %s for %s (%d pcs) is attached.", in.BuyerName, inv, domain.Rupees(amount), in.Pieces),
			DedupeKey: "invoice-msg:" + in.OrderID})
}

// CloseOrder computes the final P&L from the ledger and reports to the owner.
func (a *Activities) CloseOrder(ctx context.Context, in CloseOrderInput) (ledger.PnL, error) {
	p, err := a.Store.OrderPnL(ctx, in.TenantID, in.OrderID, in.FabricCostPaise)
	if err != nil {
		return p, err
	}
	t, err := a.Store.GetTenant(ctx, in.TenantID)
	if err != nil {
		return p, err
	}
	msg := fmt.Sprintf("Order %s closed. Invoiced %s, fabric %s, job-work %s → you keep %s. %d payouts, %d bank transfers (zero duplicates). Leaks caught: %s.",
		in.OrderCode, domain.Rupees(p.InvoicedPaise), domain.Rupees(p.FabricCostPaise), domain.Rupees(p.JobWorkPaise),
		domain.Rupees(p.ProfitPaise), p.PaymentsMade, p.BankTransfers, domain.Rupees(p.LeaksFoundPaise))
	return p, a.Note(ctx, NoteInput{TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentAccounts, Kind: "closed",
		Message: msg, DedupeKey: "closed:" + in.OrderID, ToName: t.OwnerName, ToPhone: t.OwnerPhone, Body: msg})
}

// --------------------------------------------------- Warehouse stock & Sagas

// ReserveStock acquires a ~2ms row lock on the fabric SKU and reserves meters.
func (a *Activities) ReserveStock(ctx context.Context, in StockInput) (ledger.StockReservationResult, error) {
	res, err := a.Store.ReserveStock(ctx, ledger.StockIntent{
		TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
		SKU: in.SKU, Meters: in.Meters, IdempotencyKey: in.IdempotencyKey,
	})
	if errors.Is(err, ledger.ErrNotFound) {
		return res, nonRetryable(err, "UnknownSKU")
	}
	return res, err
}

// ReleaseStock is the Saga compensation that returns reserved fabric on cancel.
func (a *Activities) ReleaseStock(ctx context.Context, in StockInput) (bool, error) {
	return a.Store.ReleaseStock(ctx, ledger.StockIntent{
		TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
		SKU: in.SKU, Meters: in.Meters, IdempotencyKey: in.IdempotencyKey,
	}, in.ReserveKey)
}

// ConsumeStock moves reserved fabric into active production once issued.
func (a *Activities) ConsumeStock(ctx context.Context, in StockInput) error {
	return a.Store.ConsumeStock(ctx, ledger.StockIntent{
		TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
		SKU: in.SKU, Meters: in.Meters, IdempotencyKey: in.IdempotencyKey,
	})
}

// RestockFabric records an inbound fabric receipt from a supplier PO.
func (a *Activities) RestockFabric(ctx context.Context, in StockInput) (float64, error) {
	return a.Store.RestockFabric(ctx, ledger.StockIntent{
		TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
		SKU: in.SKU, Meters: in.Meters, IdempotencyKey: in.IdempotencyKey,
	})
}
