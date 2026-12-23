package workflow

import (
	"context"
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/tools"
)

// TemporalLauncher implements tools.WorkflowLauncher so governed write tools
// inside AutonomousAgentWorkflow can safely launch deterministic sink workflows
// (OrderWorkflow, PurchaseWorkflow, LotWorkflow, PaymentWorkflow) without import cycles.
type TemporalLauncher struct {
	Client    client.Client
	TaskQueue string
}

func (l *TemporalLauncher) tq() string {
	if l.TaskQueue != "" {
		return l.TaskQueue
	}
	return TaskQueue
}

func (l *TemporalLauncher) StartOrderWorkflow(ctx context.Context, in domain.OrderInput) error {
	_, err := l.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    "order:" + in.OrderID,
		TaskQueue:             l.tq(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Priority:              temporal.Priority{PriorityKey: 3, FairnessKey: in.TenantID},
	}, OrderWorkflow, in)
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		return nil
	}
	return err
}

func (l *TemporalLauncher) StartPurchaseWorkflow(ctx context.Context, req tools.PurchaseLaunchRequest) error {
	wfID := "po:" + req.TenantID + ":" + req.IdempotencyKey
	_, err := l.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    wfID,
		TaskQueue:             l.tq(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Priority:              temporal.Priority{PriorityKey: 3, FairnessKey: req.TenantID},
	}, PurchaseWorkflow, PurchaseInput{
		TenantID: req.TenantID, SKU: req.SKU, SupplierName: req.SupplierName,
		Meters: req.Meters, TriggeredBy: req.TriggeredBy, ThreadID: req.ThreadID,
		IdempotencyKey: req.IdempotencyKey, PreApproved: req.PreApproved, Policy: req.Policy,
	})
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		return nil
	}
	return err
}

func (l *TemporalLauncher) StartLotWorkflow(ctx context.Context, req tools.SplitLotLaunchRequest) error {
	_, err := l.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    req.Lot.WorkflowID,
		TaskQueue:             l.tq(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Priority:              temporal.Priority{PriorityKey: 3, FairnessKey: req.TenantID},
	}, LotWorkflow, LotInput{
		UnitPricePaise: req.Order.UnitPricePaise,
		LotContext: activities.LotContext{
			TenantID: req.TenantID, OrderID: req.Order.ID, OrderCode: req.Order.Code,
			ItemName: req.Order.ItemName, Stage: req.Stage, Lot: req.Lot, Policy: req.Policy,
		},
	})
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		return nil
	}
	return err
}

func (l *TemporalLauncher) SignalSplitLot(ctx context.Context, parentWorkflowID string, notice domain.SplitLotNotice) error {
	return l.Client.SignalWorkflow(ctx, parentWorkflowID, "", SignalSplitLot, notice)
}

func (l *TemporalLauncher) SignalReassignLot(ctx context.Context, workflowID string, req domain.ReassignLotRequest) error {
	uh, err := l.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		UpdateName:   UpdateReassignLot,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		var assigned string
		if uerr := uh.Get(ctx, &assigned); uerr == nil {
			return nil
		}
	}
	return l.Client.SignalWorkflow(ctx, workflowID, "", SignalReassignLot, req)
}

func (l *TemporalLauncher) StartPaymentWorkflow(ctx context.Context, req tools.PaymentLaunchRequest) error {
	wfID := "pay:" + req.LotID + ":agent:" + req.IdempotencyKey
	_, err := l.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    wfID,
		TaskQueue:             l.tq(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Priority:              temporal.Priority{PriorityKey: 1, FairnessKey: req.TenantID},
	}, PaymentWorkflow, PaymentInput{
		Policy: req.Policy,
		Request: activities.PaymentRequest{
			TenantID: req.TenantID, OrderID: req.OrderID, LotID: req.LotID, LotCode: req.LotCode,
			KarigarID: req.KarigarID, KarigarName: req.KarigarName, KarigarPhone: req.KarigarPhone,
			Stage: req.Stage, AmountPaise: req.AmountPaise, IdempotencyKey: req.IdempotencyKey,
			Source: req.Source,
		},
	})
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		return nil
	}
	return err
}

func (l *TemporalLauncher) SignalCancelOrder(ctx context.Context, workflowID, reason string) error {
	return l.Client.SignalWorkflow(ctx, workflowID, "", SignalCancelOrder, reason)
}
