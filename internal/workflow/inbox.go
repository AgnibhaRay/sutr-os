package workflow

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
)

// InboxWorkflow is the Inbox agent: one durable run per inbound message.
// Unstructured text → LLM extraction (activity, retried, recorded) → grounded
// against the ledger → delivered as a typed signal to the agent that owns it.
// Workflow ID = message ID, so a webhook delivered twice is processed once.
func InboxWorkflow(ctx workflow.Context, in activities.ExtractInput) (activities.Route, error) {
	ctx = withActivityDefaults(ctx)
	llmCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 45 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumAttempts: 4},
	})

	var ex llm.Extraction
	if err := workflow.ExecuteActivity(llmCtx, acts.ExtractMessage, in).Get(ctx, &ex); err != nil {
		return activities.Route{}, err
	}
	var r activities.Route
	if err := workflow.ExecuteActivity(ctx, acts.ResolveMessage, activities.ResolveInput{ExtractInput: in, Extraction: ex}).Get(ctx, &r); err != nil {
		return r, err
	}

	switch r.Action {
	case activities.RouteLotReturn:
		if err := workflow.SignalExternalWorkflow(ctx, r.WorkflowID, "", SignalLotReturn, *r.Return).Get(ctx, nil); err != nil {
			note(ctx, in.TenantID, r.OrderID, domain.AgentInbox, "undeliverable",
				"Lot agent for "+r.Return.LotCode+" is no longer running; message kept for audit.", "undeliverable:"+in.ExternalID)
		}
	case activities.RouteDelivery:
		if err := workflow.SignalExternalWorkflow(ctx, r.WorkflowID, "", SignalDelivery, *r.Delivery).Get(ctx, nil); err != nil {
			note(ctx, in.TenantID, r.OrderID, domain.AgentInbox, "undeliverable",
				"Delivery note arrived but the dispatch agent isn't waiting for one.", "undeliverable:"+in.ExternalID)
		}
	case activities.RouteVendorBill:
		var pr PaymentResult
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: r.WorkflowID})
		if err := workflow.ExecuteChildWorkflow(cctx, PaymentWorkflow, PaymentInput{Request: *r.Payment, Policy: *r.Policy}).Get(ctx, &pr); err != nil {
			return r, err
		}
	}
	return r, nil
}
