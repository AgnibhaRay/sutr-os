// Command worker runs the Kedon agent fleet. Run several for horizontal scale;
// kill any of them at any time — Temporal reassigns the work and nothing is lost.
package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"time"

	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/bank"
	"github.com/AryaMajumder38/kedon-agent/internal/config"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
	"github.com/AryaMajumder38/kedon-agent/internal/schedule"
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

	c, err := dialTemporal(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	var extractor llm.Extractor = llm.RuleExtractor{}
	var agentRunner *agent.Runner
	if cfg.LLMAPIKey != "" {
		// Pooled HTTP transport so hundreds of concurrent inbox/agent activities reuse TLS connections.
		httpClient := &http.Client{
			Timeout: 25 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
			},
		}
		extractor = llm.Chain{
			Primary:  &llm.OpenAICompatible{BaseURL: cfg.LLMBaseURL, APIKey: cfg.LLMAPIKey, Model: cfg.LLMModel, HTTP: httpClient},
			Fallback: llm.RuleExtractor{},
		}
		agentRunner = &agent.Runner{
			BaseURL:  cfg.LLMBaseURL,
			APIKey:   cfg.LLMAPIKey,
			Model:    cfg.LLMModel,
			MaxSteps: 5,
			HTTP:     httpClient,
		}
		slog.Info("LLM extraction + bounded agent loops enabled", "model", cfg.LLMModel, "fallback", "rules+heuristics")
	} else {
		slog.Info("LLM offline mode: Hinglish rules + memory-backed heuristic agents (set KEDON_LLM_API_KEY for hosted LLM)")
	}

	acts := &activities.Activities{
		Store:     store,
		Bank:      &bank.MockGateway{Pool: store.Pool},
		Extractor: extractor,
		Agents:    &agent.FactoryAgents{Store: store, Runner: agentRunner},
		Chaos:     &activities.Chaos{CrashAfterTransfer: cfg.ChaosCrash},
	}
	if cfg.ChaosCrash {
		slog.Warn("💥 CHAOS MODE: this worker will kill itself right after its first bank transfer")
	}

	// Production worker pool: Go's M:N goroutine scheduler lets one binary safely
	// multiplex hundreds of concurrent workflows and I/O-bound activities with
	// explicit backpressure and graceful drain on SIGINT/SIGTERM.
	w := worker.New(c, cfg.TaskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize:     cfg.WorkerMaxActivity,
		MaxConcurrentWorkflowTaskExecutionSize: cfg.WorkerMaxWorkflow,
		MaxConcurrentActivityTaskPollers:       cfg.WorkerActivityPoll,
		MaxConcurrentWorkflowTaskPollers:       cfg.WorkerWorkflowPoll,
		WorkerStopTimeout:                      15 * time.Second,
	})
	w.RegisterWorkflow(workflow.OrderWorkflow)
	w.RegisterWorkflow(workflow.LotWorkflow)
	w.RegisterWorkflow(workflow.PaymentWorkflow)
	w.RegisterWorkflow(workflow.DispatchWorkflow)
	w.RegisterWorkflow(workflow.PurchaseWorkflow)
	w.RegisterWorkflow(workflow.InboxWorkflow)
	w.RegisterWorkflow(workflow.FactorySupervisorWorkflow)
	w.RegisterWorkflow(workflow.SupervisorTriggerWorkflow)
	w.RegisterActivity(acts)

	// Bootstrap permanent FactorySupervisorWorkflow + proactive Temporal Schedules per factory.
	if tenants, err := store.ListTenants(context.Background()); err == nil {
		for _, t := range tenants {
			demoMode := t.Policy.DaySeconds > 0 && t.Policy.DaySeconds < 3600
			if err := schedule.EnsureFactoryAutonomousLoops(context.Background(), c, cfg.TaskQueue, t.ID, demoMode); err != nil {
				slog.Warn("schedule bootstrap failed", "tenant", t.ID, "err", err)
			}
		}
	}

	slog.Info("kedon fleet worker started",
		"task_queue", cfg.TaskQueue,
		"temporal", cfg.TemporalAddress,
		"gomaxprocs", runtime.GOMAXPROCS(0),
		"max_activities", cfg.WorkerMaxActivity,
		"max_workflows", cfg.WorkerMaxWorkflow,
		"activity_pollers", cfg.WorkerActivityPoll,
	)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatal(err)
	}
}

func dialTemporal(cfg config.Config) (client.Client, error) {
	opts := client.Options{
		HostPort:  cfg.TemporalAddress,
		Namespace: cfg.Namespace,
		Logger:    tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))),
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
