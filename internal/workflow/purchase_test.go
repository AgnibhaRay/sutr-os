package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

func TestPurchaseWorkflow_AutoOrdersAndRestocks(t *testing.T) {
	env := newEnv(t)

	var createdIn activities.CreatePOInput
	var restockIn activities.StockInput
	var statusUpdates []activities.UpdatePOStatusInput
	var ctxWrites []activities.PublishContextInput
	var msgs []activities.AgentMessageInput

	env.OnActivity(acts.CreatePurchaseOrder, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.CreatePOInput) (ledger.PurchaseOrder, error) {
		createdIn = in
		return ledger.PurchaseOrder{
			ID:           "po-1",
			POCode:       "PO-101",
			SKU:          in.SKU,
			SupplierName: in.SupplierName,
			Meters:       in.Meters,
			CostPaise:    in.CostPaise,
			Status:       "ORDERED",
			TriggeredBy:  in.TriggeredBy,
		}, nil
	})
	env.OnActivity(acts.RestockFabric, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.StockInput) (float64, error) {
		restockIn = in
		return 580.0, nil
	})
	env.OnActivity(acts.UpdatePOStatus, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.UpdatePOStatusInput) error {
		statusUpdates = append(statusUpdates, in)
		return nil
	})
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.PublishContextInput) error {
		ctxWrites = append(ctxWrites, in)
		return nil
	})
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.AgentMessageInput) error {
		msgs = append(msgs, in)
		return nil
	})

	p := domain.DefaultPolicy() // ₹120/m, auto-pay ₹25,000 → auto-PO limit ₹50,000
	env.ExecuteWorkflow(PurchaseWorkflow, PurchaseInput{
		TenantID:       "t1",
		SKU:            "cambric-ivory",
		SupplierName:   "Surat Textile Mills",
		Meters:         400, // ₹48,000 <= ₹50,000 → auto-order
		TriggeredBy:    domain.AgentSupervisor,
		ThreadID:       "low-stock:cambric-ivory:k1",
		IdempotencyKey: "po:t1:cambric-ivory:k1",
		Policy:         p,
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res PurchaseResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, "PO-101", res.POCode)
	require.Equal(t, "RECEIVED", res.Status)
	require.Equal(t, 400.0, res.Meters)
	require.Equal(t, int64(48_000_00), res.CostPaise)

	require.False(t, createdIn.NeedsApproval, "PO below 2x AutoPayLimitPaise must auto-order")
	env.AssertNotCalled(t, "Escalate", mock.Anything, mock.Anything)
	require.Equal(t, "po-restock:po-1", restockIn.IdempotencyKey)
	require.Equal(t, 400.0, restockIn.Meters)
	require.Len(t, statusUpdates, 1)
	require.Equal(t, "RECEIVED", statusUpdates[0].Status)

	require.Len(t, ctxWrites, 2)
	require.Equal(t, "sku:cambric-ivory", ctxWrites[0].Scope)
	require.Equal(t, "po_active", ctxWrites[0].Key)
	require.Equal(t, "sku:cambric-ivory", ctxWrites[1].Scope)
	require.Equal(t, "po_active", ctxWrites[1].Key)
	require.Equal(t, "PO-101 received (+400m); warehouse restocked", ctxWrites[1].Summary)

	// Expect messages on creation (purchase→manager, purchase→fabric) and receipt (purchase→fabric, purchase→manager).
	require.Len(t, msgs, 4)
	require.Equal(t, domain.AgentPurchase, msgs[0].FromAgent)
	require.Equal(t, domain.AgentSupervisor, msgs[0].ToAgent)
	require.Equal(t, domain.AgentFabric, msgs[1].ToAgent)
	require.Equal(t, "po_received", msgs[2].Topic)
	require.Equal(t, domain.AgentFabric, msgs[2].ToAgent)
	require.Equal(t, "po_received", msgs[3].Topic)
	require.Equal(t, domain.AgentSupervisor, msgs[3].ToAgent)
}

func TestPurchaseWorkflow_ExpensivePOAsksOwner(t *testing.T) {
	env := newEnv(t)

	var createdIn activities.CreatePOInput
	var escalated activities.EscalateInput
	var statuses []string
	var restockCalls int

	env.OnActivity(acts.CreatePurchaseOrder, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.CreatePOInput) (ledger.PurchaseOrder, error) {
		createdIn = in
		return ledger.PurchaseOrder{
			ID:           "po-2",
			POCode:       "PO-102",
			SKU:          in.SKU,
			SupplierName: in.SupplierName,
			Meters:       in.Meters,
			CostPaise:    in.CostPaise,
			Status:       "NEEDS_APPROVAL",
			TriggeredBy:  in.TriggeredBy,
		}, nil
	})
	env.OnActivity(acts.Escalate, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.EscalateInput) (string, error) {
		escalated = in
		return "esc-po_approval", nil
	})
	env.OnActivity(acts.UpdatePOStatus, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.UpdatePOStatusInput) error {
		statuses = append(statuses, in.Status)
		return nil
	})
	env.OnActivity(acts.RestockFabric, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.StockInput) (float64, error) {
		restockCalls++
		return 800.0, nil
	})
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(acts.Note, mock.Anything, mock.Anything).Return(nil)

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{
			EscalationID: "esc-po_approval",
			Decision:     domain.DecisionApprove,
		})
	}, 2*time.Hour)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalPOReceived, "supplier dispatched early")
	}, 6*time.Hour)

	p := domain.DefaultPolicy()
	env.ExecuteWorkflow(PurchaseWorkflow, PurchaseInput{
		TenantID:       "t1",
		SKU:            "cambric-ivory",
		SupplierName:   "Surat Textile Mills",
		Meters:         600, // ₹72,000 > ₹50,000 → must escalate to owner
		TriggeredBy:    domain.AgentFabric,
		ThreadID:       "po:big",
		IdempotencyKey: "po:t1:cambric-ivory:big",
		Policy:         p,
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var res PurchaseResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, "PO-102", res.POCode)
	require.Equal(t, "RECEIVED", res.Status)
	require.Equal(t, 600.0, res.Meters)
	require.Equal(t, int64(72_000_00), res.CostPaise)

	require.True(t, createdIn.NeedsApproval)
	require.Equal(t, "po_approval", escalated.Kind)
	require.Equal(t, domain.AgentPurchase, escalated.Agent)
	require.Equal(t, []string{"ORDERED", "RECEIVED"}, statuses)
	require.Equal(t, 1, restockCalls)
}

func TestSupervisor_LowStockSpawnsPurchaseWorkflow(t *testing.T) {
	env := newEnv(t)
	env.RegisterWorkflow(FactorySupervisorWorkflow)
	// Legacy version path (before v3 agent-first cutover) still spawns PurchaseWorkflow directly.
	env.OnGetVersion("supervisor-autonomous-agents-v3", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

	var ctxWrite activities.PublishContextInput
	var msg activities.AgentMessageInput
	var spawned PurchaseInput
	var spawnCount int

	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.PublishContextInput) error {
		ctxWrite = in
		return nil
	})
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.AgentMessageInput) error {
		msg = in
		return nil
	})
	env.OnActivity(acts.GetTenantPolicy, mock.Anything, "t1").Return(domain.DefaultPolicy(), nil)
	env.OnWorkflow(PurchaseWorkflow, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in PurchaseInput) (PurchaseResult, error) {
		spawnCount++
		spawned = in
		return PurchaseResult{POCode: "PO-103", Status: "RECEIVED", Meters: in.Meters, CostPaise: 48_000_00}, nil
	})

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalSupervisorEvent, SupervisorEvent{
			Kind:   "low_stock",
			SKU:    "cambric-ivory",
			Meters: 400,
			Detail: "Order K1001 pushed cambric-ivory down to 120 m",
			Key:    "order:o1:cambric-ivory",
		})
	}, time.Second)

	env.ExecuteWorkflow(FactorySupervisorWorkflow, SupervisorState{TenantID: "t1", MaxEventsPerRun: 1})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.True(t, workflow.IsContinueAsNewError(err), "expected ContinueAsNew, got %v", err)

	var canErr *workflow.ContinueAsNewError
	require.True(t, errors.As(err, &canErr))
	var next SupervisorState
	require.NoError(t, json.Unmarshal(canErr.Input.Payloads[0].Data, &next))
	require.Equal(t, "low_stock", next.LastSweepKind)

	require.Equal(t, "sku:cambric-ivory", ctxWrite.Scope)
	require.Equal(t, "WARN", ctxWrite.Severity)
	require.Equal(t, domain.AgentSupervisor, ctxWrite.AuthorAgent)

	require.Equal(t, domain.AgentSupervisor, msg.FromAgent)
	require.Equal(t, domain.AgentProcurement, msg.ToAgent)
	require.Equal(t, "low_stock", msg.Topic)

	require.Equal(t, 1, spawnCount, "supervisor must launch PurchaseWorkflow")
	require.Equal(t, "t1", spawned.TenantID)
	require.Equal(t, "cambric-ivory", spawned.SKU)
	require.Equal(t, 400.0, spawned.Meters)
	require.Equal(t, domain.AgentSupervisor, spawned.TriggeredBy)
	require.Equal(t, "po:t1:cambric-ivory:order:o1:cambric-ivory", spawned.IdempotencyKey)
}

func TestLot_LiveReassignSignalSwitchesKarigar(t *testing.T) {
	env, f := newEnv(t), &fakeLedger{}

	var reassigned activities.ReassignLotInput
	var paidKarigarID, paidKarigarName string
	var ctxWrites []activities.PublishContextInput
	var msgs []activities.AgentMessageInput

	// Register test spies BEFORE f.mock(env) so testify matches them first.
	env.OnActivity(acts.ReassignLotKarigar, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.ReassignLotInput) error {
		reassigned = in
		return nil
	})
	env.OnActivity(acts.PublishContext, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.PublishContextInput) error {
		ctxWrites = append(ctxWrites, in)
		return nil
	})
	env.OnActivity(acts.PostAgentMessage, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.AgentMessageInput) error {
		msgs = append(msgs, in)
		return nil
	})
	env.OnActivity(acts.ReservePayment, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.PaymentRequest) (activities.ReserveResult, error) {
		paidKarigarID = in.KarigarID
		paidKarigarName = in.KarigarName
		return activities.ReserveResult{PaymentID: "pay-salma", Outcome: ledger.ReserveCreated, Status: ledger.PayPending}, nil
	})
	f.mock(env)

	// Day 7: 1st reminder goes to Rafiq.
	// Day 7 + 2h: People agent reassigns lot live from Rafiq to Salma, resetting SLA by 7 days (to day 14+2h).
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalReassignLot, domain.ReassignLotRequest{
			IdempotencyKey: "reassign-1",
			ToKarigarID:    "salma",
			ToKarigarName:  "Salma",
			ToKarigarPhone: "+91-98000-00002",
			Reason:         "Rafiq stalled; moving to Salma",
		})
	}, 7*day+2*time.Hour)

	// Day 11 (4 days after reassignment — proves SLA & chase counter were reset without escalating):
	// Salma completes and returns all 100 pieces.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalLotReturn, domain.LotReturn{
			IdempotencyKey: "salma-ret-1",
			LotCode:        "M0052",
			ChallanNo:      "CH-99",
			ReturnedUnits:  100,
			Confidence:     0.97,
			Source:         "whatsapp_text",
		})
	}, 11*day)

	env.ExecuteWorkflow(LotWorkflow, lotInput())
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var r LotResult
	require.NoError(t, env.GetWorkflowResult(&r))
	require.Equal(t, domain.LotCompleted, r.Status)
	require.Equal(t, "Salma", r.Karigar, "lot result must reflect reassigned karigar")
	require.Equal(t, 100, r.PiecesOut)
	require.Equal(t, int64(100*7000), r.PaidPaise)
	require.EqualValues(t, 1, f.chases.Load(), "only the pre-reassignment chase should have fired")
	require.Zero(t, f.esc.Load(), "resetting SLA on reassignment must avoid owner escalation")

	require.Equal(t, "lot1", reassigned.LotID)
	require.Equal(t, "salma", reassigned.NewKarigarID)
	require.Equal(t, "Salma", reassigned.NewKarigarName)
	require.Equal(t, "salma", paidKarigarID, "payout must go to Salma, not Rafiq")
	require.Equal(t, "Salma", paidKarigarName)

	require.NotEmpty(t, ctxWrites)
	require.Equal(t, "lot:M0052", ctxWrites[0].Scope)
	require.Equal(t, "reassignment", ctxWrites[0].Key)
	require.Equal(t, domain.AgentPeople, ctxWrites[0].AuthorAgent)

	require.NotEmpty(t, msgs)
	require.Equal(t, domain.AgentPeople, msgs[0].FromAgent)
	require.Equal(t, domain.AgentWork, msgs[0].ToAgent)
	require.Equal(t, "reassign", msgs[0].Topic)
}
