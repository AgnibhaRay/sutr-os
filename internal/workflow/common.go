// Package workflow is the agent fleet. Each agent is a durable Temporal
// workflow: it can wait days for a karigar, survive any crash, and resume
// exactly where it stopped. Workflows contain only decisions; every side
// effect lives in an activity.
//
//	OrderWorkflow (Order agent)            one per buyer order, runs for weeks
//	 ├─ LotWorkflow (Work-order agent)     one per lot per stage, chases karigars
//	 │   └─ PaymentWorkflow (Finance)      exactly-once payouts
//	 └─ DispatchWorkflow (Dispatch agent)  QC gate, shipping, delivery, invoice
//	InboxWorkflow (Inbox agent)            one per inbound message: LLM → signal
package workflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
)

// TaskQueue is where the fleet's workers listen.
const TaskQueue = "kedon-fleet"

// Signals and queries.
const (
	SignalOwnerDecision = "owner-decision"
	SignalLotReturn     = "lot-returned"
	SignalDelivery      = "delivery-confirmed"
	SignalCancelOrder   = "cancel-order"
	SignalReassignLot   = "reassign-lot"
	SignalPOReceived    = "po-received"
	QueryState          = "state"
)

// acts is a nil pointer used only to reference activity methods by name.
var acts *activities.Activities

func withActivityDefaults(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 20 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    20 * time.Second,
			// MaximumAttempts 0 = retry until it works. DB blips must never lose an order.
		},
	})
}

// withMoneyOptions: short timeout so a crashed payout is retried within seconds.
func withMoneyOptions(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 8 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    15 * time.Second,
		},
	})
}

// askOwner parks the workflow until the owner answers this exact escalation.
// The workflow can wait here for days at zero cost: no goroutine, no thread,
// just an event in Temporal's history. A reminder goes out once per factory day.
func askOwner(ctx workflow.Context, p domain.Policy, in activities.EscalateInput, waiting *string) (domain.OwnerDecision, error) {
	in.WorkflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	var escID string
	if err := workflow.ExecuteActivity(ctx, acts.Escalate, in).Get(ctx, &escID); err != nil {
		return domain.OwnerDecision{}, err
	}
	if waiting != nil {
		*waiting = in.Question
		defer func() { *waiting = "" }()
	}
	ch := workflow.GetSignalChannel(ctx, SignalOwnerDecision)
	for reminder := 1; ; reminder++ {
		var d domain.OwnerDecision
		got := false
		timerCtx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &d); got = true })
		sel.AddFuture(workflow.NewTimer(timerCtx, p.Day()), func(workflow.Future) {})
		sel.Select(ctx)
		cancel()
		if ctx.Err() != nil {
			return domain.OwnerDecision{}, ctx.Err()
		}
		if got {
			if d.EscalationID == escID {
				return d, nil
			}
			continue // stale answer to an older question
		}
		_ = workflow.ExecuteActivity(ctx, acts.Note, activities.NoteInput{
			TenantID: in.TenantID, OrderID: in.OrderID, Agent: in.Agent, Kind: "reminder",
			Message:   fmt.Sprintf("Still waiting for owner: %s", in.Question),
			DedupeKey: fmt.Sprintf("remind:%s:%d", escID, reminder),
		}).Get(ctx, nil)
	}
}

func note(ctx workflow.Context, tenantID, orderID, agent, kind, msg, key string) {
	_ = workflow.ExecuteActivity(ctx, acts.Note, activities.NoteInput{
		TenantID: tenantID, OrderID: orderID, Agent: agent, Kind: kind, Message: msg, DedupeKey: key,
	}).Get(ctx, nil)
}

func withBusOptions(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    500 * time.Millisecond,
			BackoffCoefficient: 2,
			MaximumAttempts:    3,
		},
	})
}

// publishContext writes a best-effort fact onto the factory's Shared Context Blackboard.
func publishContext(ctx workflow.Context, in activities.PublishContextInput) {
	_ = workflow.ExecuteActivity(withBusOptions(ctx), acts.PublishContext, in).Get(ctx, nil)
}

// postAgentMsg appends a best-effort inter-agent message onto the communication bus.
func postAgentMsg(ctx workflow.Context, in activities.AgentMessageInput) {
	_ = workflow.ExecuteActivity(withBusOptions(ctx), acts.PostAgentMessage, in).Get(ctx, nil)
}

// notifyManager signals the factory's permanent Company Manager (FactorySupervisorWorkflow)
// without failing the caller if the supervisor is not running (e.g. isolated unit tests).
func notifyManager(ctx workflow.Context, tenantID string, ev SupervisorEvent) {
	if tenantID == "" {
		return
	}
	_ = workflow.SignalExternalWorkflow(ctx, SupervisorWorkflowID(tenantID), "", SignalSupervisorEvent, ev).Get(ctx, nil)
}

type timeline struct {
	Events []domain.TimelineEvent `json:"events"`
}

func (t *timeline) add(ctx workflow.Context, agent, format string, args ...any) {
	t.Events = append(t.Events, domain.TimelineEvent{At: workflow.Now(ctx), Agent: agent, Message: fmt.Sprintf(format, args...)})
}
