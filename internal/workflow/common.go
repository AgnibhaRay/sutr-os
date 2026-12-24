// Package workflow is the agent fleet. Each agent is a durable Temporal
// workflow: it can wait days for a karigar, survive any crash, and resume
// exactly where it stopped. Workflows contain only decisions; every side
// effect lives in an activity.
//
//	OrderWorkflow (Order agent)            one per buyer order, runs for weeks
//	 ├─ LotWorkflow (Work-order agent)     one per lot per stage, chases karigars
//	 │   └─ PaymentWorkflow (Finance)      exactly-once payouts
//	 └─ DispatchWorkflow (Dispatch agent)  QC gate, shipping, delivery, invoice
//	PurchaseWorkflow (Purchase agent)      autonomous fabric replenishment POs
//	InboxWorkflow (Inbox agent)            one per inbound message: LLM → signal
//	FactorySupervisorWorkflow (Manager)    permanent entity workflow (ContinueAsNew)
package workflow

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
)

// Task queues isolate fast deterministic DB/payout work from slow LLM calls so
// an LLM burst at one factory never starves payouts for 499 other factories.
const (
	TaskQueue    = "kedon-fleet"
	TaskQueueLLM = "kedon-llm"
)

// Signals, synchronous validated Updates, and Queries.
const (
	SignalOwnerDecision = "owner-decision"
	SignalLotReturn     = "lot-returned"
	SignalDelivery      = "delivery-confirmed"
	SignalCancelOrder   = "cancel-order"
	SignalReassignLot   = "reassign-lot"
	SignalSplitLot      = "split-lot"
	SignalPOReceived    = "po-received"
	SignalAgentGoal     = "agent-goal"

	UpdateOwnerDecision = "update-owner-decision"
	UpdateReassignLot   = "update-reassign-lot"
	UpdateAgentGoal     = "update-agent-goal"

	QueryState = "state"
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

// withTenantPriority attaches Temporal Task Queue Fairness + Priority so one
// noisy factory never FIFO-starves 499 other factories sharing the worker fleet.
func withTenantPriority(ctx workflow.Context, tenantID string, priorityKey int) workflow.Context {
	opts := workflow.GetActivityOptions(ctx)
	if opts.StartToCloseTimeout == 0 {
		opts.StartToCloseTimeout = 20 * time.Second
	}
	opts.Priority = temporal.Priority{
		PriorityKey: priorityKey,
		FairnessKey: tenantID,
	}
	return workflow.WithActivityOptions(ctx, opts)
}

// withMoneyOptions: highest priority (1) and short timeout so a crashed payout
// recovers within seconds ahead of background sweeps.
func withMoneyOptions(ctx workflow.Context, tenantID string) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 8 * time.Second,
		Priority: temporal.Priority{
			PriorityKey: 1,
			FairnessKey: tenantID,
		},
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    15 * time.Second,
		},
	})
}

// withLLMOptions routes slow multi-step LLM activities to the dedicated
// rate-limited kedon-llm task queue with 90s timeout, 25s heartbeat failover,
// bounded 4-attempt retries, and per-tenant fairness.
func withLLMOptions(ctx workflow.Context, tenantID string) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueLLM,
		StartToCloseTimeout: 90 * time.Second,
		HeartbeatTimeout:    25 * time.Second,
		Priority: temporal.Priority{
			PriorityKey: 3,
			FairnessKey: tenantID,
		},
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    20 * time.Second,
			MaximumAttempts:    4,
		},
	})
}

const maxOwnerReminders = 14

// askOwner parks the workflow until the owner answers this exact escalation.
// Supports BOTH synchronous validated Temporal Updates (UpdateOwnerDecision —
// rejects stale or duplicate taps BEFORE writing history) AND legacy async
// SignalOwnerDecision. Reminder count is bounded to protect history size.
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

	// Register synchronous validated Update handler so HTTP /resolve gets atomic
	// single-winner acceptance from Temporal (zero TOCTOU split-brain).
	updateCh := workflow.NewBufferedChannel(ctx, 1)
	answered := false
	_ = workflow.SetUpdateHandlerWithOptions(
		ctx,
		UpdateOwnerDecision,
		func(uctx workflow.Context, d domain.OwnerDecision) (string, error) {
			answered = true
			updateCh.SendAsync(d)
			return d.Decision, nil
		},
		workflow.UpdateHandlerOptions{
			Validator: func(d domain.OwnerDecision) error {
				if answered {
					return errors.New("escalation already answered")
				}
				if d.EscalationID != escID {
					return fmt.Errorf("stale escalation %q (waiting on %q)", d.EscalationID, escID)
				}
				return nil
			},
		},
	)

	ch := workflow.GetSignalChannel(ctx, SignalOwnerDecision)
	for reminder := 1; ; reminder++ {
		var d domain.OwnerDecision
		got := false
		timerCtx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(updateCh, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &d); got = true })
		sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &d); got = true })
		sel.AddFuture(workflow.NewTimer(timerCtx, p.Day()), func(workflow.Future) {})
		sel.Select(ctx)
		cancel()
		if ctx.Err() != nil {
			if workflow.GetVersion(ctx, "ask-owner-cancel-cleanup", workflow.DefaultVersion, 1) >= 1 {
				dctx, _ := workflow.NewDisconnectedContext(ctx)
				_ = workflow.ExecuteActivity(withBusOptions(dctx), acts.CancelEscalation, activities.CancelEscalationInput{
					TenantID:     in.TenantID,
					EscalationID: escID,
					Reason:       "superseded by live workflow cancellation/update",
				}).Get(dctx, nil)
			}
			return domain.OwnerDecision{}, ctx.Err()
		}
		if got {
			if d.EscalationID == escID {
				answered = true
				return d, nil
			}
			continue // stale signal to an older question
		}
		if reminder <= maxOwnerReminders {
			_ = workflow.ExecuteActivity(ctx, acts.Note, activities.NoteInput{
				TenantID: in.TenantID, OrderID: in.OrderID, Agent: in.Agent, Kind: "reminder",
				Message:   fmt.Sprintf("Still waiting for owner: %s", in.Question),
				DedupeKey: fmt.Sprintf("remind:%s:%d", escID, reminder),
			}).Get(ctx, nil)
		}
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
