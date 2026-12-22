// Package config reads runtime settings from the environment.
package config

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// Config is shared by the worker, API and simulator.
type Config struct {
	DatabaseURL        string
	TemporalAddress    string
	Namespace          string
	TaskQueue          string
	TaskQueueLLM       string
	HTTPAddr           string
	ChaosCrash         bool
	BootstrapSchedules bool
	EncryptionKey      string
	WebhookSecret      string
	APIKey             string
	LLMBaseURL         string
	LLMAPIKey          string
	LLMModel           string
	LLMRateLimit       float64
	WorkerMaxActivity  int
	WorkerMaxWorkflow  int
}

// Load reads env vars with local-dev defaults matching docker-compose.yml.
func Load() Config {
	cpus := max(runtime.GOMAXPROCS(0), 2)
	return Config{
		DatabaseURL:        env("DATABASE_URL", "postgres://kedon:kedon@127.0.0.1:5433/kedon?sslmode=disable"),
		TemporalAddress:    env("TEMPORAL_ADDRESS", "127.0.0.1:7233"),
		Namespace:          env("TEMPORAL_NAMESPACE", "default"),
		TaskQueue:          env("TEMPORAL_TASK_QUEUE", "kedon-fleet"),
		TaskQueueLLM:       env("TEMPORAL_LLM_TASK_QUEUE", "kedon-llm"),
		HTTPAddr:           env("HTTP_ADDR", ":8080"),
		ChaosCrash:         truthy(os.Getenv("KEDON_CHAOS_CRASH_AFTER_TRANSFER")),
		BootstrapSchedules: envBool("KEDON_BOOTSTRAP_SCHEDULES", true),
		EncryptionKey:      os.Getenv("KEDON_ENCRYPTION_KEY"),
		WebhookSecret:      os.Getenv("KEDON_WEBHOOK_SECRET"),
		APIKey:             os.Getenv("KEDON_API_KEY"),
		LLMBaseURL:         env("KEDON_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
		LLMAPIKey:          os.Getenv("KEDON_LLM_API_KEY"),
		LLMModel:           env("KEDON_LLM_MODEL", "gemini-2.5-flash"),
		LLMRateLimit:       envFloat("LLM_ACTIVITIES_PER_SECOND", 10),
		WorkerMaxActivity:  envInt("WORKER_MAX_CONCURRENT_ACTIVITIES", cpus*32),
		WorkerMaxWorkflow:  envInt("WORKER_MAX_CONCURRENT_WORKFLOWS", cpus*64),
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			return f
		}
	}
	return def
}

func envBool(k string, def bool) bool {
	if v := os.Getenv(k); v != "" {
		return truthy(v)
	}
	return def
}

func truthy(v string) bool {
	switch strings.ToLower(v) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}
