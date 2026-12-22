// Command worker runs the Kedon agent fleet across two isolated Temporal task
// queues:
//   - kedon-fleet (core): deterministic workflows, Postgres ledger & bank payouts
//   - kedon-llm   (llm):  rate-limited LLM extraction & bounded agent loops
//
// Pollers autoscale dynamically via Temporal SDK v1.53 PollerBehaviorAutoscaling,
// and WorkerStopTimeout exceeds the longest activity timeout for zero-drop deploys.
package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/bank"
	"github.com/AryaMajumder38/kedon-agent/internal/codec"
	"github.com/AryaMajumder38/kedon-agent/internal/config"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
	"github.com/AryaMajumder38/kedon-agent/internal/schedule"
	"github.com/AryaMajumder38/kedon-agent/internal/tools"
	"github.com/AryaMajumder38/kedon-agent/internal/workflow"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	store, err := ledger.Open(context.Background(), cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	dc, err := codec.DataConverter(cfg.EncryptionKey)
	if err != nil {
		log.Fatal(err)
	}
	if cfg.EncryptionKey != "" {
		slog.Info("temporal client-side AES-256-GCM payload encryption enabled")
	}

	c, err := dialTemporal(cfg, dc)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	var extractor llm.Extractor = llm.RuleExtractor{}
	var agentRunner *agent.Runner
	var turnReasoner agent.TurnReasoner = agent.OfflineReasoner{}
	if cfg.LLMAPIKey != "" {
		httpClient := &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
			},
		}
		extractor = llm.Chain{
			Primary:            &llm.OpenAICompatible{BaseURL: cfg.LLMBaseURL, APIKey: cfg.LLMAPIKey, Model: cfg.LLMModel, HTTP: httpClient},
			Fallback:           llm.RuleExtractor{},
			PropagateTransient: true, // let Temporal retry transient 429/5xx before final-attempt fallback
		}
		agentRunner = &agent.Runner{
			BaseURL:         cfg.LLMBaseURL,
			APIKey:          cfg.LLMAPIKey,
			Model:           cfg.LLMModel,
			MaxSteps:        5,
			MaxTokens:       2048,
			MaxToolsPerStep: 4,
			HTTP:            httpClient,
			OnStep: func(ctx context.Context, step int) {
				defer func() { _ = recover() }()
				activity.RecordHeartbeat(ctx, step)
			},
		}
		turnReasoner = &agent.OpenAITurnReasoner{
			BaseURL: cfg.LLMBaseURL,
			APIKey:  cfg.LLMAPIKey,
			Model:   cfg.LLMModel,
			HTTP:    httpClient,
		}
		slog.Info("Autonomous LLM agents + bounded loops enabled", "model", cfg.LLMModel, "llm_queue", cfg.TaskQueueLLM)
	} else {
		slog.Info("LLM offline mode: Hinglish rules + offline multi-turn agent reasoner (set KEDON_LLM_API_KEY for live probabilistic LLM agents)")
	}

	launcher := &workflow.TemporalLauncher{Client: c, TaskQueue: cfg.TaskQueue}
	acts := &activities.Activities{
		Store:     store,
		Bank:      &bank.MockGateway{Pool: store.Pool},
		Extractor: extractor,
		Agents:    &agent.FactoryAgents{Store: store, Runner: agentRunner},
		Reasoner:  turnReasoner,
		ToolExec:  tools.NewExecutor(store, launcher),
		Chaos:     &activities.Chaos{CrashAfterTransfer: cfg.ChaosCrash},
	}
	if cfg.ChaosCrash {
		slog.Warn("💥 CHAOS MODE: this worker will kill itself right after its first bank transfer")
	}

	// 1. Core Worker (fast deterministic workflows, Postgres ledger, bank payouts).
	coreWorker := worker.New(c, cfg.TaskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize:     cfg.WorkerMaxActivity,
		MaxConcurrentWorkflowTaskExecutionSize: cfg.WorkerMaxWorkflow,
		WorkflowTaskPollerBehavior:             worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{InitialNumberOfPollers: 4, MinimumNumberOfPollers: 2, MaximumNumberOfPollers: 32}),
		ActivityTaskPollerBehavior:             worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{InitialNumberOfPollers: 4, MinimumNumberOfPollers: 2, MaximumNumberOfPollers: 32}),
		WorkerStopTimeout:                      55 * time.Second,
	})
	coreWorker.RegisterWorkflow(workflow.OrderWorkflow)
	coreWorker.RegisterWorkflow(workflow.LotWorkflow)
	coreWorker.RegisterWorkflow(workflow.PaymentWorkflow)
	coreWorker.RegisterWorkflow(workflow.DispatchWorkflow)
	coreWorker.RegisterWorkflow(workflow.PurchaseWorkflow)
	coreWorker.RegisterWorkflow(workflow.InboxWorkflow)
	coreWorker.RegisterWorkflow(workflow.FactorySupervisorWorkflow)
	coreWorker.RegisterWorkflow(workflow.SupervisorTriggerWorkflow)
	coreWorker.RegisterWorkflow(workflow.AutonomousAgentWorkflow)
	coreWorker.RegisterActivity(acts)

	// 2. Dedicated LLM Worker (isolated rate-limited queue so slow LLM calls never starve payouts).
	llmWorker := worker.New(c, cfg.TaskQueueLLM, worker.Options{
		DisableWorkflowWorker:              true,
		MaxConcurrentActivityExecutionSize: max(8, cfg.WorkerMaxActivity/4),
		TaskQueueActivitiesPerSecond:       cfg.LLMRateLimit,
		ActivityTaskPollerBehavior:         worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{InitialNumberOfPollers: 2, MinimumNumberOfPollers: 1, MaximumNumberOfPollers: 16}),
		WorkerStopTimeout:                  95 * time.Second,
	})
	llmWorker.RegisterActivity(acts)

	if cfg.BootstrapSchedules {
		if tenants, err := store.ListTenants(context.Background()); err == nil {
			for _, t := range tenants {
				demoMode := t.Policy.DaySeconds > 0 && t.Policy.DaySeconds < 3600
				if err := schedule.EnsureFactoryAutonomousLoops(context.Background(), c, cfg.TaskQueue, t.ID, demoMode); err != nil {
					slog.Warn("schedule bootstrap failed", "tenant", t.ID, "err", err)
				}
			}
		}
	}

	if err := coreWorker.Start(); err != nil {
		log.Fatal(err)
	}
	if err := llmWorker.Start(); err != nil {
		coreWorker.Stop()
		log.Fatal(err)
	}

	slog.Info("kedon fleet workers started",
		"core_queue", cfg.TaskQueue,
		"llm_queue", cfg.TaskQueueLLM,
		"llm_rps", cfg.LLMRateLimit,
		"temporal", cfg.TemporalAddress,
		"gomaxprocs", runtime.GOMAXPROCS(0),
		"max_activities", cfg.WorkerMaxActivity,
		"max_workflows", cfg.WorkerMaxWorkflow,
		"poller_autoscaling", true,
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	slog.Info("draining core and llm workers gracefully")
	llmWorker.Stop()
	coreWorker.Stop()
}

func dialTemporal(cfg config.Config, dc converter.DataConverter) (client.Client, error) {
	opts := client.Options{
		HostPort:      cfg.TemporalAddress,
		Namespace:     cfg.Namespace,
		DataConverter: dc,
		Logger:        tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))),
	}
	var err error
	for range 20 {
		var c client.Client
		if c, err = client.Dial(opts); err == nil {
			return c, nil
		}
		time.Sleep(time.Second)
	}
	return nil, err
}
