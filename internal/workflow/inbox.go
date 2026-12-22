package workflow

import (
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

// InboxWorkflow is the Inbox agent: one durable run per inbound message.
// Started Temporal-first with WorkflowID = inbox:<tenant>:<external_id>, so a
// webhook delivered twice is processed once with zero Postgres/Temporal dual-write loss.
func InboxWorkflow(ctx workflow.Context, in activities.ExtractInput) (activities.Route, error) {
	ctx = withTenantPriority(withActivityDefaults(ctx), in.TenantID, 3)

	var ex llm.Extraction
	if err := workflow.ExecuteActivity(withLLMOptions(ctx, in.TenantID), acts.ExtractMessage, in).Get(ctx, &ex); err != nil {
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
		// Detach PaymentWorkflow (ABANDON) so InboxWorkflow finishes immediately
		// rather than staying open for days if the vendor bill needs owner approval.
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:        r.WorkflowID,
			ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
		})
		f := workflow.ExecuteChildWorkflow(cctx, PaymentWorkflow, PaymentInput{Request: *r.Payment, Policy: *r.Policy})
		if err := f.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			return r, err
		}
	case activities.RouteAgentComms:
		// Spawn autonomous CommsNegotiatorAgent tagged with CaMeL UNTRUSTED_EXTERNAL
		// taint so it can negotiate in Hinglish and delegate floor recovery to Ops
		// while being strictly blocked from sensitive financial/order write sinks.
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:        r.WorkflowID,
			ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
		})
		goal := fmt.Sprintf("Inbound WhatsApp from %s (external_id=%s, intent=%s, lot=%s): %q. Verify state in Postgres, reply respectfully in Hinglish, and delegate recovery to 'ops' if needed.",
			in.Sender, in.ExternalID, ex.Intent, ex.LotCode, in.Text)
		f := workflow.ExecuteChildWorkflow(cctx, AutonomousAgentWorkflow, AgentMissionInput{
			TenantID:   in.TenantID,
			AgentName:  domain.AgentComms,
			Goal:       goal,
			SenderRole: "system",
			ThreadID:   "wa:" + in.ExternalID,
			TaintLevel: policy.TaintUntrustedExternal,
		})
		if err := f.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			return r, err
		}
	}
	return r, nil
}
