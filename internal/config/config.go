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
	HTTPAddr           string
	ChaosCrash         bool
	LLMBaseURL         string
	LLMAPIKey          string
	LLMModel           string
	WorkerMaxActivity  int
	WorkerMaxWorkflow  int
	WorkerActivityPoll int
	WorkerWorkflowPoll int
}

// Load reads env vars with local-dev defaults matching docker-compose.yml.
func Load() Config {
	cpus := max(runtime.GOMAXPROCS(0), 2)
	return Config{
		DatabaseURL:        env("DATABASE_URL", "postgres://kedon:kedon@127.0.0.1:5433/kedon?sslmode=disable"),
		TemporalAddress:    env("TEMPORAL_ADDRESS", "127.0.0.1:7233"),
		Namespace:          env("TEMPORAL_NAMESPACE", "default"),
		TaskQueue:          env("TEMPORAL_TASK_QUEUE", "kedon-fleet"),
		HTTPAddr:           env("HTTP_ADDR", ":8080"),
		ChaosCrash:         truthy(os.Getenv("KEDON_CHAOS_CRASH_AFTER_TRANSFER")),
		LLMBaseURL:         env("KEDON_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
		LLMAPIKey:          os.Getenv("KEDON_LLM_API_KEY"),
		LLMModel:           env("KEDON_LLM_MODEL", "gemini-2.5-flash"),
		WorkerMaxActivity:  envInt("WORKER_MAX_CONCURRENT_ACTIVITIES", cpus*32),
		WorkerMaxWorkflow:  envInt("WORKER_MAX_CONCURRENT_WORKFLOWS", cpus*64),
		WorkerActivityPoll: envInt("WORKER_ACTIVITY_POLLERS", max(4, cpus)),
		WorkerWorkflowPoll: envInt("WORKER_WORKFLOW_POLLERS", max(4, cpus)),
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

func truthy(v string) bool {
	switch strings.ToLower(v) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}
