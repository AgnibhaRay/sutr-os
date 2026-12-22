package workflow

import (
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

// SignalSupervisorEvent wakes the permanent FactorySupervisorWorkflow.
const SignalSupervisorEvent = "supervisor-event"

// SupervisorEvent is one proactive sweep tick or real-time exception sent to
// the factory's long-lived entity workflow.
type SupervisorEvent struct {
	Kind   string  `json:"kind"` // standup | stock_audit | quality_audit | invoice_chase | low_stock | duplicate_bill | lot_delayed | order_delivered
	Detail string  `json:"detail,omitempty"`
	Key    string  `json:"key"`
	SKU    string  `json:"sku,omitempty"`
	Meters float64 `json:"meters,omitempty"`
	Entity string  `json:"entity,omitempty"`
}

// SupervisorState is the compact state carried across ContinueAsNew boundaries
// so one entity workflow can run for years without hitting Temporal's 50k event cap.
type SupervisorState struct {
	TenantID        string            `json:"tenant_id"`
	CycleCount      int               `json:"cycle_count"`        // increments on every ContinueAsNew
	EventsInRun     int               `json:"events_in_run"`      // resets to 0 on ContinueAsNew
	MaxEventsPerRun int               `json:"max_events_per_run"` // default 200 (lower in tests)
	PendingSignals  []SupervisorEvent `json:"pending_signals,omitempty"`
	LastSweepKind   string            `json:"last_sweep_kind,omitempty"`
	LastSummary     string            `json:"last_summary,omitempty"`
	LastSweepAt     time.Time         `json:"last_sweep_at,omitempty"`
}

// SupervisorWorkflowID is the deterministic entity ID for a factory.
func SupervisorWorkflowID(tenantID string) string { return "supervisor:" + tenantID }

// FactorySupervisorWorkflow is a permanent Entity Workflow (one per factory)
// that runs indefinitely across years using safe ContinueAsNew log compaction:
//  1. Processes any PendingSignals carried over from the previous run.
//  2. Waits on SignalSupervisorEvent for proactive Temporal Schedules.
//  3. Before calling ContinueAsNew, drains EVERY buffered signal with
//     ch.ReceiveAsync so zero signals are ever dropped during handoff.
func FactorySupervisorWorkflow(ctx workflow.Context, st SupervisorState) error {
	ctx = withTenantPriority(withActivityDefaults(ctx), st.TenantID, 5)
	if st.MaxEventsPerRun <= 0 {
		st.MaxEventsPerRun = 200
	}
	if err := workflow.SetQueryHandler(ctx, QueryState, func() (SupervisorState, error) { return st, nil }); err != nil {
		return err
	}

	ch := workflow.GetSignalChannel(ctx, SignalSupervisorEvent)

	handle := func(ev SupervisorEvent) error {
		key := ev.Key
		if key == "" {
			key = fmt.Sprintf("%s:%d:%d", ev.Kind, st.CycleCount, st.EventsInRun)
		}
		var summary string
		switch ev.Kind {
		case "low_stock":
			sku := ev.SKU
			if sku == "" {
				sku = "cambric-ivory"
			}
			meters := ev.Meters
			if meters <= 0 {
				meters = 400
			}
			detail := ev.Detail
			if detail == "" {
				detail = fmt.Sprintf("Low stock alert on %s; requesting %.0f m replenishment", sku, meters)
			}
			threadID := "low-stock:" + sku + ":" + key
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    st.TenantID,
				Scope:       "sku:" + sku,
				Key:         "low_stock",
				AuthorAgent: domain.AgentSupervisor,
				Severity:    "WARN",
				Summary:     detail,
				Data:        map[string]any{"sku": sku, "meters": meters, "key": key},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  st.TenantID,
				ThreadID:  threadID,
				FromAgent: domain.AgentSupervisor,
				ToAgent:   domain.AgentPurchase,
				Topic:     "low_stock",
				Body:      fmt.Sprintf("Low stock on %s (%s). Raise autonomous PO for %.0f m immediately.", sku, detail, meters),
				Payload:   map[string]any{"sku": sku, "meters": meters, "key": key},
				DedupeKey: "mgr-low-stock:" + key,
			})
			var policy domain.Policy
			if err := workflow.ExecuteActivity(ctx, acts.GetTenantPolicy, st.TenantID).Get(ctx, &policy); err != nil {
				return err
			}
			poWorkflowID := "po:" + st.TenantID + ":" + sku + ":" + key
			cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
				WorkflowID:        poWorkflowID,
				ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
			})
			f := workflow.ExecuteChildWorkflow(cctx, PurchaseWorkflow, PurchaseInput{
				TenantID:       st.TenantID,
				SKU:            sku,
				SupplierName:   "Surat Textile Mills",
				Meters:         meters,
				TriggeredBy:    domain.AgentSupervisor,
				ThreadID:       threadID,
				IdempotencyKey: poWorkflowID,
				Policy:         policy,
			})
			// Wait only for child workflow start acknowledgement so the supervisor
			// loop never blocks on supplier transit and safely rotates ContinueAsNew.
			_ = f.GetChildWorkflowExecution().Get(ctx, nil)
			summary = fmt.Sprintf("Dispatched PurchaseWorkflow %s for %.0f m of %s", poWorkflowID, meters, sku)

		case "duplicate_bill":
			entity := ev.Entity
			if entity == "" {
				entity = "unknown"
			}
			detail := ev.Detail
			if detail == "" {
				detail = fmt.Sprintf("Duplicate bill detected from vendor %s", entity)
			}
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    st.TenantID,
				Scope:       "vendor:" + entity,
				Key:         "vendor_risk",
				AuthorAgent: domain.AgentSupervisor,
				Severity:    "CRITICAL",
				Summary:     detail,
				Data:        map[string]any{"vendor": entity, "key": key},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  st.TenantID,
				ThreadID:  "vendor-risk:" + entity + ":" + key,
				FromAgent: domain.AgentSupervisor,
				ToAgent:   domain.AgentPeople,
				Topic:     "vendor_risk",
				Body:      fmt.Sprintf("CRITICAL vendor risk on %s: %s. Review before assigning new lots.", entity, detail),
				Payload:   map[string]any{"vendor": entity, "detail": detail},
				DedupeKey: "mgr-vendor-risk:" + key,
			})
			summary = "Flagged CRITICAL vendor risk for " + entity

		case "lot_delayed":
			entity := ev.Entity
			if entity == "" {
				entity = "unknown"
			}
			detail := ev.Detail
			if detail == "" {
				detail = fmt.Sprintf("Lot %s is delayed past max reminders", entity)
			}
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    st.TenantID,
				Scope:       "lot:" + entity,
				Key:         "delay_alert",
				AuthorAgent: domain.AgentSupervisor,
				Severity:    "WARN",
				Summary:     detail,
				Data:        map[string]any{"lot": entity, "key": key},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  st.TenantID,
				ThreadID:  "lot-delayed:" + entity + ":" + key,
				FromAgent: domain.AgentSupervisor,
				ToAgent:   domain.AgentPeople,
				Topic:     "lot_delayed",
				Body:      fmt.Sprintf("Lot %s delayed: %s. Evaluate backup karigar for live reassignment.", entity, detail),
				Payload:   map[string]any{"lot": entity, "detail": detail},
				DedupeKey: "mgr-lot-delayed:" + key,
			})
			summary = "Alerted People agent of delayed lot " + entity

		case "order_delivered":
			entity := ev.Entity
			if entity == "" {
				entity = "unknown"
			}
			detail := ev.Detail
			if detail == "" {
				detail = fmt.Sprintf("Order for buyer %s delivered and closed", entity)
			}
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    st.TenantID,
				Scope:       "buyer:" + entity,
				Key:         "buyer_fulfilled",
				AuthorAgent: domain.AgentSupervisor,
				Severity:    "INFO",
				Summary:     detail,
				Data:        map[string]any{"buyer": entity, "key": key},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  st.TenantID,
				ThreadID:  "buyer-fulfilled:" + entity + ":" + key,
				FromAgent: domain.AgentSupervisor,
				ToAgent:   domain.AgentSales,
				Topic:     "buyer_fulfilled",
				Body:      fmt.Sprintf("Buyer %s fulfilled: %s. Safe to prioritize repeat orders.", entity, detail),
				Payload:   map[string]any{"buyer": entity, "detail": detail},
				DedupeKey: "mgr-buyer-fulfilled:" + key,
			})
			summary = "Notified Sales agent of fulfilled buyer " + entity

		case "autonomous_directive":
			goal := ev.Detail
			if goal == "" {
				goal = "Run autonomous factory health audit and resolve active bottlenecks."
			}
			missionID := "agent:" + st.TenantID + ":manager:" + key
			cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
				WorkflowID:        missionID,
				ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
			})
			f := workflow.ExecuteChildWorkflow(cctx, AutonomousAgentWorkflow, AgentMissionInput{
				TenantID:   st.TenantID,
				AgentName:  domain.AgentSupervisor,
				Goal:       goal,
				SenderRole: "system",
				ThreadID:   missionID,
				TaintLevel: policy.TaintTrusted,
			})
			_ = f.GetChildWorkflowExecution().Get(ctx, nil)
			summary = "Dispatched autonomous CompanyManagerAgent " + missionID

		default:
			if err := workflow.ExecuteActivity(ctx, acts.RunSupervisorSweep, activities.SweepInput{
				TenantID: st.TenantID, Kind: ev.Kind, DedupeKey: key,
			}).Get(ctx, &summary); err != nil {
				return err
			}
		}
		st.EventsInRun++
		st.LastSweepKind = ev.Kind
		st.LastSummary = summary
		st.LastSweepAt = workflow.Now(ctx)
		return nil
	}

	// 1. Drain any signals carried across the previous ContinueAsNew boundary.
	pending := st.PendingSignals
	st.PendingSignals = nil
	for _, ev := range pending {
		if err := handle(ev); err != nil {
			return err
		}
	}

	// 2. Main event loop: wait for scheduled ticks or live factory signals.
	for {
		shouldRotate := workflow.GetInfo(ctx).GetContinueAsNewSuggested() || st.EventsInRun >= st.MaxEventsPerRun
		if shouldRotate {
			// CRITICAL: Drain all buffered signals non-blockingly before returning
			// ContinueAsNew, and do NOT yield (no activity/timer) after the drain.
			var carry []SupervisorEvent
			for {
				var ev SupervisorEvent
				if !ch.ReceiveAsync(&ev) {
					break
				}
				carry = append(carry, ev)
			}
			next := st
			next.CycleCount++
			next.EventsInRun = 0
			next.PendingSignals = carry
			return workflow.NewContinueAsNewError(ctx, FactorySupervisorWorkflow, next)
		}

		var ev SupervisorEvent
		var got bool
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &ev); got = true })
		sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
		sel.Select(ctx)
		if !got || ctx.Err() != nil {
			return ctx.Err()
		}
		if err := handle(ev); err != nil {
			return err
		}
	}
}

// TriggerInput is fired by a Temporal Schedule to wake the factory supervisor.
type TriggerInput struct {
	TenantID string `json:"tenant_id"`
	Kind     string `json:"kind"`
}

// SupervisorTriggerWorkflow is a tiny schedule target that signals the
// factory's permanent FactorySupervisorWorkflow with a deterministic dedupe key.
func SupervisorTriggerWorkflow(ctx workflow.Context, in TriggerInput) error {
	ev := SupervisorEvent{
		Kind: in.Kind,
		Key:  fmt.Sprintf("%s:%s:%s", in.Kind, in.TenantID, workflow.GetInfo(ctx).WorkflowExecution.ID),
	}
	return workflow.SignalExternalWorkflow(ctx, SupervisorWorkflowID(in.TenantID), "", SignalSupervisorEvent, ev).Get(ctx, nil)
}
