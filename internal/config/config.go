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
	DatabaseURL           string
	TemporalAddress       string
	Namespace             string
	TaskQueue             string
	TaskQueueLLM          string
	HTTPAddr              string
	ChaosCrash            bool
	BootstrapSchedules    bool
	EncryptionKey         string
	WebhookSecret         string
	APIKey                string
	AuthTokens            string // optional: comma-separated token:tenantID:role entries (server-bound RBAC + tenant scoping)
	RequireAuth           bool   // fail closed when no APIKey/AuthTokens configured
	AllowUnsignedWebhooks bool   // opt-in override when API auth is enabled without WebhookSecret
	LLMBaseURL            string
	LLMAPIKey             string
	LLMModel              string
	LLMRateLimit          float64
	WorkerMaxActivity     int
	WorkerMaxWorkflow     int
}

// Load reads env vars with local-dev defaults matching docker-compose.yml.
// Auto-detects KEDON_LLM_API_KEY, OPENAI_API_KEY, GEMINI_API_KEY, or GROQ_API_KEY
// so live probabilistic agents activate immediately with any standard provider key.
func Load() Config {
	cpus := max(runtime.GOMAXPROCS(0), 2)
	llmKey, llmBase, llmModel := resolveLLMConfig()
	return Config{
		DatabaseURL:           env("DATABASE_URL", "postgres://kedon:kedon@127.0.0.1:5433/kedon?sslmode=disable"),
		TemporalAddress:       env("TEMPORAL_ADDRESS", "127.0.0.1:7233"),
		Namespace:             env("TEMPORAL_NAMESPACE", "default"),
		TaskQueue:             env("TEMPORAL_TASK_QUEUE", "kedon-fleet"),
		TaskQueueLLM:          env("TEMPORAL_LLM_TASK_QUEUE", "kedon-llm"),
		HTTPAddr:              env("HTTP_ADDR", ":8080"),
		ChaosCrash:            truthy(os.Getenv("KEDON_CHAOS_CRASH_AFTER_TRANSFER")),
		BootstrapSchedules:    envBool("KEDON_BOOTSTRAP_SCHEDULES", true),
		EncryptionKey:         os.Getenv("KEDON_ENCRYPTION_KEY"),
		WebhookSecret:         os.Getenv("KEDON_WEBHOOK_SECRET"),
		APIKey:                os.Getenv("KEDON_API_KEY"),
		AuthTokens:            os.Getenv("KEDON_AUTH_TOKENS"),
		RequireAuth:           truthy(os.Getenv("KEDON_REQUIRE_AUTH")),
		AllowUnsignedWebhooks: truthy(os.Getenv("KEDON_ALLOW_UNSIGNED_WEBHOOKS")),
		LLMBaseURL:            llmBase,
		LLMAPIKey:             llmKey,
		LLMModel:              llmModel,
		LLMRateLimit:          envFloat("LLM_ACTIVITIES_PER_SECOND", 10),
		WorkerMaxActivity:     envInt("WORKER_MAX_CONCURRENT_ACTIVITIES", cpus*32),
		WorkerMaxWorkflow:     envInt("WORKER_MAX_CONCURRENT_WORKFLOWS", cpus*64),
	}
}

func resolveLLMConfig() (apiKey, baseURL, model string) {
	switch {
	case os.Getenv("KEDON_LLM_API_KEY") != "":
		return os.Getenv("KEDON_LLM_API_KEY"),
			env("KEDON_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
			env("KEDON_LLM_MODEL", "gemini-2.5-flash")
	case os.Getenv("OPENAI_API_KEY") != "":
		return os.Getenv("OPENAI_API_KEY"),
			env("KEDON_LLM_BASE_URL", "https://api.openai.com/v1"),
			env("KEDON_LLM_MODEL", "gpt-4o-mini")
	case os.Getenv("GEMINI_API_KEY") != "":
		return os.Getenv("GEMINI_API_KEY"),
			env("KEDON_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
			env("KEDON_LLM_MODEL", "gemini-2.5-flash")
	case os.Getenv("GROQ_API_KEY") != "":
		return os.Getenv("GROQ_API_KEY"),
			env("KEDON_LLM_BASE_URL", "https://api.groq.com/openai/v1"),
			env("KEDON_LLM_MODEL", "llama-3.3-70b-versatile")
	default:
		return "",
			env("KEDON_LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
			env("KEDON_LLM_MODEL", "gemini-2.5-flash")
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
