// Package schedule registers durable Temporal Schedules and boots each
// factory's permanent FactorySupervisorWorkflow so the fleet runs proactively
// across months and years without external cron jobs.
package schedule

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
	"github.com/AryaMajumder38/kedon-agent/internal/workflow"
)

type spec struct {
	kind     string
	prodCron string
	demoEach time.Duration
}

var defaultSpecs = []spec{
	{kind: "standup", prodCron: "0 9 * * *", demoEach: 45 * time.Second},        // 09:00 IST daily
	{kind: "stock_audit", prodCron: "0 10 * * *", demoEach: 60 * time.Second},   // 10:00 IST daily
	{kind: "quality_audit", prodCron: "0 9 * * 1", demoEach: 90 * time.Second},  // 09:00 IST Mondays
	{kind: "invoice_chase", prodCron: "0 18 * * *", demoEach: 75 * time.Second}, // 18:00 IST daily
}

// EnsureFactoryAutonomousLoops idempotently starts the permanent
// FactorySupervisorWorkflow and registers all 4 proactive Temporal Schedules
// for a tenant using full tenantID (zero prefix collisions) plus schedule
// jitter (prevents 500-factory 09:00 IST thundering herds).
func EnsureFactoryAutonomousLoops(ctx context.Context, c client.Client, taskQueue, tenantID string, demoMode bool) error {
	// 1. Ensure permanent Supervisor & Always-On CompanyManagerAgent Entity are running.
	_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    workflow.SupervisorWorkflowID(tenantID),
		TaskQueue:             taskQueue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
	}, workflow.FactorySupervisorWorkflow, workflow.SupervisorState{TenantID: tenantID})
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if err != nil && !errors.As(err, &already) {
		return fmt.Errorf("start supervisor %s: %w", tenantID, err)
	}

	_, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    workflow.ManagerAgentWorkflowID(tenantID),
		TaskQueue:             taskQueue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
	}, workflow.AutonomousAgentWorkflow, workflow.AgentMissionInput{
		TenantID:       tenantID,
		AgentName:      domain.AgentSupervisor,
		SenderRole:     "system",
		ThreadID:       workflow.ManagerAgentWorkflowID(tenantID),
		TaintLevel:     policy.TaintTrusted,
		Persistent:     true,
		MaxGoalsPerRun: 25,
	})
	if err != nil && !errors.As(err, &already) {
		return fmt.Errorf("start persistent manager agent %s: %w", tenantID, err)
	}

	// 2. Ensure all 4 proactive Temporal Schedules exist with Overlap=SKIP + Jitter.
	sc := c.ScheduleClient()
	for _, s := range defaultSpecs {
		id := fmt.Sprintf("kedon-%s-%s", s.kind, tenantID)
		schedSpec := client.ScheduleSpec{
			TimeZoneName: "Asia/Kolkata",
		}
		if demoMode {
			schedSpec.Intervals = []client.ScheduleIntervalSpec{{Every: s.demoEach}}
			schedSpec.Jitter = 5 * time.Second
		} else {
			schedSpec.CronExpressions = []string{s.prodCron}
			schedSpec.Jitter = 15 * time.Minute
		}
		_, err := sc.Create(ctx, client.ScheduleOptions{
			ID:      id,
			Spec:    schedSpec,
			Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			Action: &client.ScheduleWorkflowAction{
				ID:        fmt.Sprintf("trigger-%s-%s", s.kind, tenantID),
				Workflow:  workflow.SupervisorTriggerWorkflow,
				Args:      []any{workflow.TriggerInput{TenantID: tenantID, Kind: s.kind}},
				TaskQueue: taskQueue,
			},
		})
		if err != nil {
			var alreadyExists *serviceerror.AlreadyExists
			var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
			msg := strings.ToLower(err.Error())
			if !errors.As(err, &alreadyExists) && !errors.As(err, &alreadyStarted) &&
				!strings.Contains(msg, "already exists") && !strings.Contains(msg, "already running") {
				return fmt.Errorf("create schedule %s: %w", id, err)
			}
		}
	}
	slog.Info("proactive schedules ready", "tenant", tenantID, "demo_mode", demoMode, "schedules", len(defaultSpecs))
	return nil
}
