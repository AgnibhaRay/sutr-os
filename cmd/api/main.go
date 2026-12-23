// Command api serves the order intake API, the inbox webhook, owner decisions,
// Company Manager directives, and the live fleet console at http://localhost:8080.
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	tlog "go.temporal.io/sdk/log"

	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/api"
	"github.com/AryaMajumder38/kedon-agent/internal/codec"
	"github.com/AryaMajumder38/kedon-agent/internal/config"
	"github.com/AryaMajumder38/kedon-agent/internal/harness"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/manager"
)

func main() {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := ledger.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	dc, err := codec.DataConverter(cfg.EncryptionKey)
	if err != nil {
		log.Fatal(err)
	}

	c, err := dialTemporal(cfg, dc)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	var runner *agent.Runner
	if cfg.LLMAPIKey != "" {
		runner = &agent.Runner{
			BaseURL:         cfg.LLMBaseURL,
			APIKey:          cfg.LLMAPIKey,
			Model:           cfg.LLMModel,
			MaxSteps:        4,
			MaxTokens:       768,
			MaxToolsPerStep: 4,
			HTTP: &http.Client{
				Timeout: 20 * time.Second,
				Transport: &http.Transport{
					MaxIdleConns:        64,
					MaxIdleConnsPerHost: 32,
					IdleConnTimeout:     90 * time.Second,
				},
			},
		}
	}

	h := harness.NewEngine(store, runner)
	mgr := manager.New(store, h, &manager.TemporalDispatcher{Client: c, TaskQueue: cfg.TaskQueue}, runner)

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewServer(api.Options{
			Store:                 store,
			Temporal:              c,
			TaskQueue:             cfg.TaskQueue,
			Harness:               h,
			Manager:               mgr,
			APIKey:                cfg.APIKey,
			AuthTokens:            api.ParseAuthTokens(cfg.AuthTokens),
			RequireAuth:           cfg.RequireAuth,
			AllowUnsignedWebhooks: cfg.AllowUnsignedWebhooks,
			WebhookSecret:         cfg.WebhookSecret,
		}).Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      70 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		listenURL := "http://" + cfg.HTTPAddr
		if strings.HasPrefix(cfg.HTTPAddr, ":") {
			listenURL = "http://localhost" + cfg.HTTPAddr
		}
		slog.Info("kedon api + console",
			"url", listenURL,
			"task_queue", cfg.TaskQueue,
			"api_auth", cfg.RequireAuth || cfg.APIKey != "" || cfg.AuthTokens != "",
			"webhook_hmac", cfg.WebhookSecret != "",
			"payload_encryption", cfg.EncryptionKey != "",
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatal(err)
		}
	case <-ctx.Done():
		slog.Info("shutting down api gracefully")
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			slog.Error("graceful shutdown failed", "err", err)
		}
	}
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
