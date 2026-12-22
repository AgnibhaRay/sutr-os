package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRunner_BoundedToolCallingAndReadOnlyAllowlist(t *testing.T) {
	var turn atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := turn.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			// Turn 1: model calls one permitted read-only tool AND tries a forbidden write tool.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{
							{"id": "tc1", "type": "function", "function": map[string]any{"name": "get_candidates", "arguments": `{"role":"tailor"}`}},
							{"id": "tc2", "type": "function", "function": map[string]any{"name": "transfer_money", "arguments": `{"amount":99999}`}},
						},
					},
				}},
			})
			return
		}
		// Turn 2: model returns structured JSON proposal after observing tool results.
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{
					"role":    "assistant",
					"content": `{"action":"reassign","suggested_karigar":"Salma","reason":"Salma is idle","confidence":0.91}`,
				},
			}},
		})
	}))
	defer srv.Close()

	var readCalled atomic.Bool
	r := &Runner{BaseURL: srv.URL, APIKey: "test-key", Model: "mock-llm", MaxSteps: 4}
	out, trace, err := r.Run(context.Background(), "sys", "user", []Tool{{
		Name: "get_candidates",
		Run: func(context.Context, json.RawMessage) (any, error) {
			readCalled.Store(true)
			return []string{"Salma"}, nil
		},
	}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !readCalled.Load() {
		t.Fatal("expected read-only tool to execute")
	}
	if len(trace) != 2 {
		t.Fatalf("expected 2 trace steps, got %d", len(trace))
	}
	if trace[1].Tool != "transfer_money" || trace[1].Result != `{"error":"tool not permitted (read-only allowlist)"}` {
		t.Fatalf("forbidden write tool must be blocked, got %+v", trace[1])
	}
	var prop TriageProposal
	if err := json.Unmarshal([]byte(out), &prop); err != nil || prop.SuggestedKarigar != "Salma" {
		t.Fatalf("unexpected proposal: %q (%v)", out, err)
	}
}

func TestRunner_EnforcesMaxStepsOnRunawayModel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{
					"role": "assistant",
					"tool_calls": []map[string]any{
						{"id": "loop", "type": "function", "function": map[string]any{"name": "noop", "arguments": `{}`}},
					},
				},
			}},
		})
	}))
	defer srv.Close()

	r := &Runner{BaseURL: srv.URL, APIKey: "test-key", Model: "loop-llm", MaxSteps: 3}
	_, trace, err := r.Run(context.Background(), "sys", "user", []Tool{{
		Name: "noop",
		Run:  func(context.Context, json.RawMessage) (any, error) { return "ok", nil },
	}})
	if !errors.Is(err, ErrMaxStepsExceeded) {
		t.Fatalf("expected ErrMaxStepsExceeded, got %v", err)
	}
	if len(trace) != 3 {
		t.Fatalf("expected strictly 3 bounded steps, got %d", len(trace))
	}
}
