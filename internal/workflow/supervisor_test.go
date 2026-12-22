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
)

func TestSupervisor_ContinueAsNewDrainsBufferedSignalsWithoutLoss(t *testing.T) {
	env := newEnv(t)
	env.RegisterWorkflow(FactorySupervisorWorkflow)

	var sweeps []string
	env.OnActivity(acts.RunSupervisorSweep, mock.Anything, mock.Anything).Return(func(_ context.Context, in activities.SweepInput) (string, error) {
		sweeps = append(sweeps, in.Kind)
		return "ok:" + in.Kind, nil
	})

	// Send 3 signals while MaxEventsPerRun = 2.
	// Signal 3 sits buffered when event #2 completes and triggers ContinueAsNew.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalSupervisorEvent, SupervisorEvent{Kind: "standup", Key: "k1"})
		env.SignalWorkflow(SignalSupervisorEvent, SupervisorEvent{Kind: "stock_audit", Key: "k2"})
		env.SignalWorkflow(SignalSupervisorEvent, SupervisorEvent{Kind: "quality_audit", Key: "k3"})
	}, time.Second)

	env.ExecuteWorkflow(FactorySupervisorWorkflow, SupervisorState{TenantID: "t1", MaxEventsPerRun: 2})
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.True(t, workflow.IsContinueAsNewError(err), "expected ContinueAsNew error, got %v", err)

	var canErr *workflow.ContinueAsNewError
	require.True(t, errors.As(err, &canErr))
	require.Equal(t, []string{"standup", "stock_audit"}, sweeps)

	// Verify the 3rd buffered signal was drained into nextState.PendingSignals (zero drops!).
	require.NotNil(t, canErr.Input)
	require.Len(t, canErr.Input.Payloads, 1)
	var next SupervisorState
	require.NoError(t, json.Unmarshal(canErr.Input.Payloads[0].Data, &next))
	require.Equal(t, 1, next.CycleCount)
	require.Equal(t, 0, next.EventsInRun)
	require.Len(t, next.PendingSignals, 1, "buffered signal must be carried into next ContinueAsNew run")
	require.Equal(t, "quality_audit", next.PendingSignals[0].Kind)
}

func TestLot_GetVersionPreservesLegacyOrdersAndEnablesV1Triage(t *testing.T) {
	// 1. Legacy order (started before deploy): DefaultVersion skips Ops agent, TriageLateLot & RememberFact.
	envLegacy, fLegacy := newEnv(t), &fakeLedger{}
	fLegacy.mock(envLegacy)
	envLegacy.OnGetVersion("lot-bus-comms", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	envLegacy.OnGetVersion("lot-autonomous-ops-v3", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	envLegacy.OnGetVersion("lot-exception-triage", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	envLegacy.OnGetVersion("lot-episodic-memory", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	envLegacy.RegisterDelayedCallback(func() {
		envLegacy.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", ReturnedUnits: 60, Confidence: 0.95})
	}, 3*day)
	envLegacy.RegisterDelayedCallback(func() {
		envLegacy.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-lot_late", Decision: domain.DecisionCloseShort})
	}, 9*day+time.Hour)
	envLegacy.ExecuteWorkflow(LotWorkflow, lotInput())
	require.NoError(t, envLegacy.GetWorkflowError())
	envLegacy.AssertNotCalled(t, "TriageLateLot", mock.Anything, mock.Anything)
	envLegacy.AssertNotCalled(t, "RememberFact", mock.Anything, mock.Anything)

	// 2. New order (v1/v3): runs ProductionOpsAgent (falls back to Triage when no auto-write) and records episodic memory.
	envV1, fV1 := newEnv(t), &fakeLedger{}
	fV1.mock(envV1)
	envV1.OnWorkflow(AutonomousAgentWorkflow, mock.Anything, mock.Anything).Return(AgentMissionResult{
		Status: "COMPLETED", WritesExecuted: 0, FinalAnswer: "escalate to owner",
	}, nil)
	envV1.RegisterDelayedCallback(func() {
		envV1.SignalWorkflow(SignalLotReturn, domain.LotReturn{IdempotencyKey: "m1", ReturnedUnits: 60, Confidence: 0.95})
	}, 3*day)
	envV1.RegisterDelayedCallback(func() {
		envV1.SignalWorkflow(SignalOwnerDecision, domain.OwnerDecision{EscalationID: "esc-lot_late", Decision: domain.DecisionCloseShort})
	}, 9*day+time.Hour)
	envV1.ExecuteWorkflow(LotWorkflow, lotInput())
	require.NoError(t, envV1.GetWorkflowError())
	require.EqualValues(t, 1, fV1.triages.Load(), "v1 lot must invoke Exception Triage Agent")
	require.EqualValues(t, 1, fV1.mems.Load(), "v1 lot must distill episodic memory")
}
