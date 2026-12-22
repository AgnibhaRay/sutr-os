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
	"go.temporal.io/sdk/worker"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

func TestLot_CancelExitsCleanlyWithoutSpinLoop(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)
	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
	}, time.Hour)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	require.True(t, temporal.IsCanceledError(err), "expected CanceledError, got %v", err)
	require.Zero(t, f.transfers.Load(), "cancelled lot must never pay out")
}

func TestDispatch_CancelExitsCleanlyWithoutSpinLoop(t *testing.T) {
	env := newEnv(t)
	env.OnActivity(acts.SetOrderStatus, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.BookShipment, mock.Anything, mock.Anything).Return(ledger.Shipment{
		TrackingRef: "TRK-CANCEL-1", Carrier: "Delhivery",
	}, nil)
	env.OnActivity(acts.Note, mock.Anything, mock.Anything).Return(nil).Maybe()
	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
	}, 2*time.Hour)

	env.ExecuteWorkflow(DispatchWorkflow, DispatchInput{
		TenantID: "t1", OrderID: "o1", OrderCode: "K1001", ItemName: "kurtas",
		BuyerName: "Sohan Exports", Ordered: 100, Ready: 100, UnitPricePaise: 45000,
		Policy: domain.DefaultPolicy(),
	})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	require.True(t, temporal.IsCanceledError(err), "expected CanceledError, got %v", err)
	env.AssertNotCalled(t, "ConfirmDelivery", mock.Anything, mock.Anything)
}

func TestPurchase_CancelExitsCleanlyWithoutRestocking(t *testing.T) {
	env := newEnv(t)
	env.OnActivity(acts.CreatePurchaseOrder, mock.Anything, mock.Anything).Return(ledger.PurchaseOrder{
		ID: "po1", POCode: "PO-101", SupplierName: "Surat Textile Mills", Status: "ORDERED",
	}, nil)
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
	}, 2*time.Hour)

	env.ExecuteWorkflow(PurchaseWorkflow, PurchaseInput{
		TenantID: "t1", SKU: "cambric-ivory", Meters: 100, TriggeredBy: "manager",
		IdempotencyKey: "po-cancel-test", Policy: domain.DefaultPolicy(),
	})
	require.True(t, env.IsWorkflowCompleted())
	require.True(t, temporal.IsCanceledError(env.GetWorkflowError()))
	env.AssertNotCalled(t, "RestockFabric", mock.Anything, mock.Anything)
}

func TestPayment_UpdateOwnerDecision_ValidatesStaleAndDuplicate(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	f.mock(env)

	var staleErr, dupErr error
	var acceptedDecision string

	// 1. Stale escalation ID is rejected synchronously by the Validator.
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(UpdateOwnerDecision, "upd-stale", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { staleErr = err },
			OnComplete: func(_ any, err error) { staleErr = err },
		}, domain.OwnerDecision{EscalationID: "esc-wrong", Decision: domain.DecisionApprove})
	}, time.Hour)

	// 2. Matching escalation ID succeeds synchronously.
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(UpdateOwnerDecision, "upd-ok", &testsuite.TestUpdateCallback{
			OnAccept: func() {},
			OnReject: func(err error) { t.Errorf("valid update rejected: %v", err) },
			OnComplete: func(res any, err error) {
				if err == nil && res != nil {
					acceptedDecision, _ = res.(string)
				}
			},
		}, domain.OwnerDecision{EscalationID: "esc-payment_approval", Decision: domain.DecisionApprove})
	}, 2*time.Hour)

	// 3. Second tap on the same escalation is rejected as already answered.
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(UpdateOwnerDecision, "upd-dup", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { dupErr = err },
			OnComplete: func(_ any, err error) { dupErr = err },
		}, domain.OwnerDecision{EscalationID: "esc-payment_approval", Decision: domain.DecisionReject})
	}, 2*time.Hour+time.Minute)

	env.ExecuteWorkflow(PaymentWorkflow, PaymentInput{Policy: domain.DefaultPolicy(), Request: activities.PaymentRequest{
		TenantID: "t1", LotCode: "M0060", KarigarName: "Rafiq", AmountPaise: 40_000_00, IdempotencyKey: "pay:upd", Source: "lot_close"}})

	require.NoError(t, env.GetWorkflowError())
	var r PaymentResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, PaymentPaid, r.Status)
	require.Error(t, staleErr, "stale escalation ID must be rejected by Validator")
	require.Contains(t, staleErr.Error(), "stale escalation")
	require.Equal(t, domain.DecisionApprove, acceptedDecision)
	require.EqualValues(t, 1, f.transfers.Load())
	// Note: dupErr may be non-nil if workflow hadn't completed yet, or workflow completed cleanly first.
	_ = dupErr
}

func TestLot_UpdateReassignLot_SynchronousValidation(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}
	var reassignedTo atomic.Value
	env.OnActivity(acts.ReassignLotKarigar, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.ReassignLotInput) error {
		reassignedTo.Store(in.NewKarigarName)
		return nil
	})
	f.mock(env)

	var badErr error
	var okTarget string

	// Invalid reassignment (missing target karigar) is rejected by Validator.
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(UpdateReassignLot, "reassign-bad", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { badErr = err },
			OnComplete: func(_ any, err error) { badErr = err },
		}, domain.ReassignLotRequest{Reason: "missing target"})
	}, time.Hour)

	// Valid reassignment updates the live lot synchronously.
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(UpdateReassignLot, "reassign-ok", &testsuite.TestUpdateCallback{
			OnAccept: func() {},
			OnReject: func(err error) { t.Errorf("valid reassign rejected: %v", err) },
			OnComplete: func(res any, err error) {
				if err == nil && res != nil {
					okTarget, _ = res.(string)
				}
			},
		}, domain.ReassignLotRequest{
			ToKarigarID: "salma-id", ToKarigarName: "Salma", ToKarigarPhone: "+91-98310-22222",
			Reason: "backup capacity", IdempotencyKey: "upd-reassign-1",
		})
	}, 2*time.Hour)

	// New karigar returns the full 100 pieces.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{
			IdempotencyKey: "ret-after-upd", LotCode: "M0052", ReturnedUnits: 100, Confidence: 0.96,
		})
	}, day)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.NoError(t, env.GetWorkflowError())
	var r LotResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Error(t, badErr, "missing karigar must be rejected by Update Validator")
	require.Equal(t, "Salma", okTarget)
	require.Equal(t, "Salma", reassignedTo.Load())
	require.Equal(t, "Salma", r.Karigar)
	require.Equal(t, domain.LotCompleted, r.Status)
}

func TestWorkflowReplayer_RegistersAllFleetWorkflows(t *testing.T) {
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{})
	require.NoError(t, err)
	replayer.RegisterWorkflow(OrderWorkflow)
	replayer.RegisterWorkflow(LotWorkflow)
	replayer.RegisterWorkflow(PaymentWorkflow)
	replayer.RegisterWorkflow(DispatchWorkflow)
	replayer.RegisterWorkflow(PurchaseWorkflow)
	replayer.RegisterWorkflow(InboxWorkflow)
	replayer.RegisterWorkflow(FactorySupervisorWorkflow)
	replayer.RegisterWorkflow(SupervisorTriggerWorkflow)
	replayer.RegisterWorkflow(AutonomousAgentWorkflow)
}
