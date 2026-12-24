package workflow

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/bank"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// These tests run weeks of factory time in milliseconds: Temporal's test
// environment skips timers, so a 7-day SLA, two reminders and an owner who
// answers two days later all execute instantly and deterministically.

var t0 = time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)

const day = 24 * time.Hour

func newEnv(t *testing.T) *testsuite.TestWorkflowEnvironment {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetStartTime(t0)
	env.RegisterWorkflow(LotWorkflow)
	env.RegisterWorkflow(PaymentWorkflow)
	env.RegisterWorkflow(DispatchWorkflow)
	env.RegisterWorkflow(PurchaseWorkflow)
	env.RegisterWorkflow(AutonomousAgentWorkflow)
	env.RegisterActivity(&activities.Activities{})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, SignalSupervisorEvent, mock.Anything).Return(nil).Maybe()
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, SignalAgentGoal, mock.Anything).Return(nil).Maybe()
	return env
}

func lotInput() LotInput {
	p := domain.DefaultPolicy()
	s := p.Stages[1] // stitching, pieces, 0.5% tolerance, ₹70/pc
	return LotInput{UnitPricePaise: 45000, LotContext: activities.LotContext{
		TenantID: "t1", OrderID: "o1", OrderCode: "K1001", ItemName: "kurtas", Stage: s, Policy: p,
		Lot: domain.LotAssignment{LotID: "lot1", LotCode: "M0052", KarigarID: "rafiq", KarigarName: "Rafiq",
			Units: 100, PiecesIn: 100, SLADueAt: t0.Add(7 * day), WorkflowID: "lot:lot1"},
	}}
}

// fakeLedger mocks the activities a lot touches, keeping a running balance like Postgres would.
type fakeLedger struct {
	returned, rejected                    float64
	chases, transfers, esc, triages, mems atomic.Int32
	escKinds                              []string
	cancelledEscs                         []string
	closedStatus                          string
	shortValue, rejectValue               int64
}

func (f *fakeLedger) mock(env *testsuite.TestWorkflowEnvironment) {
	env.OnActivity(acts.IssueLot, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.Note, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.ChaseKarigar, mock.Anything, mock.Anything).Return(func(context.Context, activities.ChaseInput) error {
		f.chases.Add(1)
		return nil
	})
	env.OnActivity(acts.Escalate, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.EscalateInput) (string, error) {
		f.esc.Add(1)
		f.escKinds = append(f.escKinds, in.Kind)
		return "esc-" + in.Kind, nil
	})
	env.OnActivity(acts.RecordReturn, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.RecordReturnInput) (activities.Balance, error) {
		f.returned += in.Return.ReturnedUnits
		f.rejected += in.Return.RejectedUnits
		return activities.Balance{Issued: in.Lot.Units, Returned: f.returned, Rejected: f.rejected, New: true}, nil
	})
	env.OnActivity(acts.CloseLot, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.CloseLotInput) error {
		f.closedStatus, f.shortValue, f.rejectValue = in.Status, in.ShortValuePaise, in.RejectedValuePaise
		return nil
	})
	env.OnActivity(acts.ReservePayment, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.PaymentRequest) (activities.ReserveResult, error) {
		st := ledger.PayPending
		if in.NeedsApproval {
			st = ledger.PayNeedsApproval
		}
		return activities.ReserveResult{PaymentID: "pay1", Outcome: ledger.ReserveCreated, Status: st}, nil
	})
	env.OnActivity(acts.SetPaymentStatus, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.ExecuteTransfer, mock.Anything, mock.Anything).Return(func(context.Context, activities.TransferInput) (bank.TransferResult, error) {
		f.transfers.Add(1)
		return bank.TransferResult{BankRef: "UTR0000000001"}, nil
	})
	env.OnActivity(acts.MarkPaid, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.TriageLateLot, mock.Anything, mock.Anything).Return(func(context.Context, activities.TriageInput) (agent.TriageProposal, error) {
		f.triages.Add(1)
		return agent.TriageProposal{Action: domain.DecisionCloseShort, Reason: "test triage", Confidence: 0.9, Source: "heuristic"}, nil
	})
	env.OnActivity(acts.RememberFact, mock.Anything, mock.Anything).Return(func(context.Context, activities.RememberInput) error {
		f.mems.Add(1)
		return nil
	})
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.ReassignLotKarigar, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.CancelEscalation, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.CancelEscalationInput) error {
		f.cancelledEscs = append(f.cancelledEscs, in.EscalationID)
		return nil
	}).Maybe()
}

func TestLot_HappyPathIsFullyAutonomous(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", LotCode: "M0052", ReturnedUnits: 98, RejectedUnits: 2, Confidence: 0.92, Source: "whatsapp_text"})
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", LotCode: "M0052", ReturnedUnits: 98, RejectedUnits: 2, Confidence: 0.92}) // webhook fired twice
	}, 3*day)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var r LotResult
	require.NoError(t, env.GetWorkflowResult(&r))

	require.Equal(t, domain.LotCompleted, r.Status)
	require.Equal(t, 98, r.PiecesOut)
	require.Equal(t, int64(98*7000), r.PaidPaise, "paid for 98 good pieces only")
	require.Equal(t, float64(98), f.returned, "duplicate signal must not double-count")
	require.Equal(t, int64(2*7000), f.rejectValue)
	require.Zero(t, f.esc.Load(), "no human needed")
	require.Zero(t, f.chases.Load())
	require.EqualValues(t, 1, f.transfers.Load())
}

func TestLot_LateKarigarIsChasedThenEscalatedThenClosedShort(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)
	env.OnWorkflow(AutonomousAgentWorkflow, mock.Anything, mock.Anything).Return(AgentMissionResult{
		Status: "COMPLETED", WritesExecuted: 0, FinalAnswer: "no free backup available",
	}, nil)
	// Partial return on day 3, then silence. SLA day 7 → reminders day 7 and 8 → owner asked day 9.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", ReturnedUnits: 60, Confidence: 0.95})
	}, 3*day)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-lot_late", Decision: domain.DecisionCloseShort})
	}, 9*day+2*time.Hour)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.NoError(t, env.GetWorkflowError())
	var r LotResult
	require.NoError(t, env.GetWorkflowResult(&r))

	require.EqualValues(t, 2, f.chases.Load(), "policy allows 2 reminders before escalating")
	require.Equal(t, []string{"lot_late"}, f.escKinds)
	require.Equal(t, domain.LotShortClosed, r.Status)
	require.Equal(t, 60, r.PiecesOut)
	require.Equal(t, 39.5, r.Recon.ShortUnits, "40 missing minus 0.5 allowance")
	require.Equal(t, int64(395*45000/10), f.shortValue, "short pieces valued at order price")
	require.Equal(t, int64(60*7000), r.PaidPaise, "never pay for work that didn't come back")
}

func TestLot_LowConfidenceReadingAsksOwnerWhoCorrectsIt(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", ReturnedUnits: 95, Confidence: 0.55,
			Source: "whatsapp_text", RawText: "Rafiq: M0052 wapas, 95 ke aas paas"})
	}, 2*day)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-confirm_return", Decision: domain.DecisionConfirm,
			Correction: &domain.LotReturn{ReturnedUnits: 100}})
	}, 2*day+time.Hour)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{"confirm_return"}, f.escKinds)
	require.Equal(t, float64(100), f.returned, "owner's correction is what gets recorded")
	require.Equal(t, domain.LotCompleted, f.closedStatus)
}

func TestLot_ImpossibleQuantityIsNeverRecordedWithoutOwner(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", ReturnedUnits: 1000, Confidence: 0.99})
	}, day)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-confirm_return", Decision: domain.DecisionReject})
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m2", ReturnedUnits: 100, Confidence: 0.99})
	}, day+time.Hour)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, float64(100), f.returned, "the 1000 was rejected by the owner and never hit the ledger")
}

func TestPayment_DuplicateBillIsBlockedAndReported(t *testing.T) {
	env := newEnv(t)
	var finding activities.FindingInput
	env.OnActivity(acts.ReservePayment, mock.Anything, mock.Anything).Return(activities.ReserveResult{
		PaymentID: "pay1", Outcome: ledger.ReserveDuplicate, Status: ledger.PayPaid, ExistingAmount: 12_008_00, BankRef: "UTR42"}, nil)
	env.OnActivity(acts.RecordFinding, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.FindingInput) error {
		finding = in
		return nil
	})
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(nil)
	env.ExecuteWorkflow(PaymentWorkflow, PaymentInput{Policy: domain.DefaultPolicy(), Request: activities.PaymentRequest{
		LotCode: "M0051", KarigarName: "Maa Tara Dyeing", ChallanNo: "2241", AmountPaise: 12_160_00, IdempotencyKey: "bill:x", Source: "vendor_bill"}})
	require.NoError(t, env.GetWorkflowError())
	var r PaymentResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, PaymentDuplicate, r.Status)
	require.Equal(t, domain.FindingDuplicateBill, finding.Kind)
	require.Equal(t, int64(12_160_00), finding.AmountPaise)
	env.AssertNotCalled(t, "ExecuteTransfer", mock.Anything, mock.Anything)
}

func TestPayment_AboveLimitWaitsForOwner(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-payment_approval", Decision: domain.DecisionApprove})
	}, 3*day) // owner is busy for 3 days; the workflow just waits (with daily reminders)
	env.ExecuteWorkflow(PaymentWorkflow, PaymentInput{Policy: domain.DefaultPolicy(), Request: activities.PaymentRequest{
		LotCode: "M0060", KarigarName: "Rafiq", AmountPaise: 40_000_00, IdempotencyKey: "pay:x", Source: "lot_close"}})
	require.NoError(t, env.GetWorkflowError())
	var r PaymentResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, PaymentPaid, r.Status)
	require.Equal(t, []string{"payment_approval"}, f.escKinds)
	require.EqualValues(t, 1, f.transfers.Load())
}

func TestOrder_RunsEveryStageAndClosesTheBooks(t *testing.T) {
	env := newEnv(t)
	p := domain.DefaultPolicy()
	in := domain.OrderInput{TenantID: "t1", OrderID: "o1", OrderCode: "K1001", BuyerName: "Sohan Exports", ItemName: "kurtas",
		Quantity: 200, UnitPricePaise: 45000, DueDate: t0.Add(40 * day), Policy: p}

	env.OnActivity(acts.AssessOrder, mock.Anything, mock.Anything).Return(func(_ context.Context, a activities.AssessInput) (domain.Assessment, error) {
		return domain.AssessOrder(a.Order.Policy, a.Order.Quantity, a.Order.UnitPricePaise, a.Now, a.Order.DueDate), nil
	})
	env.OnActivity(acts.ReserveStock, mock.Anything, mock.Anything).Return(ledger.StockReservationResult{Reserved: true, AvailableAfter: 680}, nil)
	env.OnActivity(acts.ConsumeStock, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.SetOrderStatus, mock.Anything, mock.Anything).Return(nil)
	var stages []string
	env.OnActivity(acts.PlanStage, mock.Anything, mock.Anything).Return(func(_ context.Context, ps activities.PlanStageInput) ([]domain.LotAssignment, error) {
		stages = append(stages, ps.Stage.Name)
		half := ps.PiecesIn / 2
		return []domain.LotAssignment{
			{LotID: ps.Stage.Name + "-1", LotCode: "A", PiecesIn: half, WorkflowID: "lot:" + ps.Stage.Name + "-1"},
			{LotID: ps.Stage.Name + "-2", LotCode: "B", PiecesIn: ps.PiecesIn - half, WorkflowID: "lot:" + ps.Stage.Name + "-2"},
		}, nil
	})
	// Each lot loses one piece: 200 → 198 → 196 → 194 → 192.
	env.OnWorkflow(LotWorkflow, mock.Anything, mock.Anything).Return(func(_ workflow.Context, l LotInput) (LotResult, error) {
		return LotResult{LotCode: l.Lot.LotCode, PiecesOut: l.Lot.PiecesIn - 1, PaidPaise: 1000}, nil
	})
	var dispatched DispatchInput
	env.OnWorkflow(DispatchWorkflow, mock.Anything, mock.Anything).Return(func(_ workflow.Context, d DispatchInput) (DispatchResult, error) {
		dispatched = d
		return DispatchResult{Status: domain.OrderDelivered, Pieces: d.Ready}, nil
	})
	env.OnActivity(acts.CloseOrder, mock.Anything, mock.Anything).Return(ledger.PnL{ProfitPaise: 11_974_00}, nil)
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(OrderWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	var r OrderResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, []string{"dyeing", "stitching", "embroidery", "finishing"}, stages, "runs THIS factory's pipeline, in order")
	require.Equal(t, 192, dispatched.Ready)
	require.Equal(t, domain.OrderDelivered, r.Status)

	v, err := env.QueryWorkflow(QueryState)
	require.NoError(t, err)
	var st OrderState
	require.NoError(t, v.Get(&st))
	require.Len(t, st.Stages, 4)
	require.Equal(t, int64(2000), st.Stages[0].PaidPaise)
}

func TestOrder_BigOrderNeedsOwnerAndCanBeDeclined(t *testing.T) {
	env := newEnv(t)
	in := domain.OrderInput{TenantID: "t1", OrderID: "o2", OrderCode: "K1002", BuyerName: "Big Buyer", ItemName: "kurtas",
		Quantity: 2000, UnitPricePaise: 45000, DueDate: t0.Add(60 * day), Policy: domain.DefaultPolicy()}
	env.OnActivity(acts.AssessOrder, mock.Anything, mock.Anything).Return(func(_ context.Context, a activities.AssessInput) (domain.Assessment, error) {
		return domain.AssessOrder(a.Order.Policy, a.Order.Quantity, a.Order.UnitPricePaise, a.Now, a.Order.DueDate), nil
	})
	env.OnActivity(acts.Escalate, mock.Anything, mock.Anything).Return("esc-1", nil)
	env.OnActivity(acts.SetOrderStatus, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-1", Decision: domain.DecisionReject})
	}, time.Hour)
	env.ExecuteWorkflow(OrderWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	var r OrderResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, domain.OrderRejected, r.Status)
	env.AssertNotCalled(t, "PlanStage", mock.Anything, mock.Anything)
}

func TestOrder_StockShortfallRestocksThenSagaReleasesOnFailure(t *testing.T) {
	env := newEnv(t)
	in := domain.OrderInput{TenantID: "t1", OrderID: "o3", OrderCode: "K1003", BuyerName: "Restock Buyer", ItemName: "kurtas",
		FabricSKU: "cambric-ivory", Quantity: 200, UnitPricePaise: 45000, DueDate: t0.Add(40 * day), Policy: domain.DefaultPolicy()}

	env.OnActivity(acts.AssessOrder, mock.Anything, mock.Anything).Return(func(_ context.Context, a activities.AssessInput) (domain.Assessment, error) {
		return domain.AssessOrder(a.Order.Policy, a.Order.Quantity, a.Order.UnitPricePaise, a.Now, a.Order.DueDate), nil
	})
	var reserveCalls atomic.Int32
	env.OnActivity(acts.ReserveStock, mock.Anything, mock.Anything).Return(func(context.Context, activities.StockInput) (ledger.StockReservationResult, error) {
		if reserveCalls.Add(1) == 1 {
			return ledger.StockReservationResult{Reserved: false, AvailableAfter: 100, ShortBy: 220}, nil
		}
		return ledger.StockReservationResult{Reserved: true, AvailableAfter: 200}, nil
	})
	env.OnActivity(acts.Escalate, mock.Anything, mock.Anything).Return("esc-stock", nil)
	env.OnWorkflow(AutonomousAgentWorkflow, mock.Anything, mock.Anything).Return(AgentMissionResult{
		Status: "COMPLETED", WritesExecuted: 0, FinalAnswer: "no open PO in transit",
	}, nil)
	env.OnActivity(acts.RestockFabric, mock.Anything, mock.Anything).Return(520.0, nil)
	env.OnActivity(acts.SetOrderStatus, mock.Anything, mock.Anything).Return(nil)
	// Simulate no dyer available after fabric was reserved -> Saga must release the reserved fabric.
	env.OnActivity(acts.PlanStage, mock.Anything, mock.Anything).Return(nil, temporal.NewNonRetryableApplicationError("no dyer available", "NoKarigar", nil))
	var released atomic.Bool
	env.OnActivity(acts.ReleaseStock, mock.Anything, mock.Anything).Return(func(context.Context, activities.StockInput) (bool, error) {
		released.Store(true)
		return true, nil
	})

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-stock", Decision: domain.DecisionRestock})
	}, time.Hour)

	env.ExecuteWorkflow(OrderWorkflow, in)
	require.Error(t, env.GetWorkflowError())
	require.True(t, released.Load(), "Saga compensation must release reserved fabric when planning fails")
	require.EqualValues(t, 2, reserveCalls.Load())
}

func TestOrder_CancelSignalInterruptsWaitAndMarksCancelled(t *testing.T) {
	env := newEnv(t)
	in := domain.OrderInput{TenantID: "t1", OrderID: "o4", OrderCode: "K1004", BuyerName: "Cancel Buyer", ItemName: "kurtas",
		FabricSKU: "cambric-ivory", Quantity: 200, UnitPricePaise: 45000, DueDate: t0.Add(40 * day), Policy: domain.DefaultPolicy()}

	env.OnActivity(acts.AssessOrder, mock.Anything, mock.Anything).Return(func(_ context.Context, a activities.AssessInput) (domain.Assessment, error) {
		return domain.AssessOrder(a.Order.Policy, a.Order.Quantity, a.Order.UnitPricePaise, a.Now, a.Order.DueDate), nil
	})
	env.OnActivity(acts.ReserveStock, mock.Anything, mock.Anything).Return(ledger.StockReservationResult{Reserved: false, AvailableAfter: 50, ShortBy: 270}, nil)
	var releaseChecked atomic.Bool
	env.OnActivity(acts.ReleaseStock, mock.Anything, mock.Anything).Return(func(context.Context, activities.StockInput) (bool, error) {
		releaseChecked.Store(true)
		return false, nil
	})
	env.OnActivity(acts.Escalate, mock.Anything, mock.Anything).Return("esc-stock-cancel", nil)
	env.OnWorkflow(AutonomousAgentWorkflow, mock.Anything, mock.Anything).Return(AgentMissionResult{
		Status: "COMPLETED", WritesExecuted: 0, FinalAnswer: "shortfall confirmed",
	}, nil)
	env.OnActivity(acts.SetOrderStatus, mock.Anything, mock.Anything).Return(nil)

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalCancelOrder, "buyer cancelled order")
	}, 2*time.Hour)

	env.ExecuteWorkflow(OrderWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	var r OrderResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, domain.OrderCancelled, r.Status)
	require.True(t, releaseChecked.Load(), "cancel Saga must invoke idempotent ReleaseStock whenever ReserveStock was attempted")
}
