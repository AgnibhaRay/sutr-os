// Package agent runs bounded, tool-calling LLM reasoning loops inside Temporal
// activities. Every tool exposed to the LLM is strictly READ-ONLY; the loop
// emits a typed proposal that deterministic Go code validates against Policy
// before any ledger write or payout can occur.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// ErrMaxStepsExceeded stops runaway LLM loops cleanly.
var ErrMaxStepsExceeded = errors.New("agent: max reasoning steps exceeded")

// Tool is one read-only capability an agent can invoke during investigation.
type Tool struct {
	Name        string
	Description string
	Parameters  map[string]any // JSON Schema object
	Run         func(ctx context.Context, args json.RawMessage) (any, error)
}

// Step records one tool call in the agent's audit trace.
type Step struct {
	Step   int    `json:"step"`
	Tool   string `json:"tool"`
	Args   string `json:"args"`
	Result string `json:"result"`
}

// Runner drives a bounded OpenAI-compatible tool-calling loop.
type Runner struct {
	BaseURL  string
	APIKey   string
	Model    string
	MaxSteps int
	HTTP     *http.Client
}

type chatMsg struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []toolCall `json:"tool_calls,omitempty"`
}

type toolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// Run executes up to MaxSteps of (think -> read-only tool call -> observe) and
// returns the model's final JSON string plus its full tool-call trace.
func (r *Runner) Run(ctx context.Context, systemPrompt, userPrompt string, tools []Tool) (string, []Step, error) {
	if r == nil || r.APIKey == "" {
		return "", nil, errors.New("agent: LLM not configured")
	}
	maxSteps := r.MaxSteps
	if maxSteps <= 0 {
		maxSteps = 5
	}
	byName := make(map[string]Tool, len(tools))
	toolDefs := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		byName[t.Name] = t
		params := t.Parameters
		if params == nil {
			params = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		toolDefs = append(toolDefs, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        t.Name,
				"description": t.Description,
				"parameters":  params,
			},
		})
	}

	msgs := []chatMsg{
		{Role: "system", Content: systemPrompt},
		{Role: "user", Content: userPrompt},
	}
	hc := r.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 25 * time.Second}
	}

	var trace []Step
	for step := 1; step <= maxSteps; step++ {
		payload := map[string]any{
			"model":       r.Model,
			"temperature": 0,
			"messages":    msgs,
		}
		if len(toolDefs) > 0 && step < maxSteps {
			payload["tools"] = toolDefs
		}
		rawReq, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			strings.TrimRight(r.BaseURL, "/")+"/chat/completions", bytes.NewReader(rawReq))
		if err != nil {
			return "", trace, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+r.APIKey)

		resp, err := hc.Do(req)
		if err != nil {
			return "", trace, err
		}
		rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return "", trace, fmt.Errorf("agent: HTTP %d: %s", resp.StatusCode, clip(string(rawResp), 240))
		}

		var env struct {
			Choices []struct {
				Message chatMsg `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(rawResp, &env); err != nil || len(env.Choices) == 0 {
			return "", trace, errors.New("agent: invalid response envelope")
		}
		reply := env.Choices[0].Message
		msgs = append(msgs, reply)

		if len(reply.ToolCalls) == 0 {
			content := stripFences(reply.Content)
			return content, trace, nil
		}

		// Execute requested read-only tools. Unknown/write tools are refused cleanly.
		for _, tc := range reply.ToolCalls {
			tool, ok := byName[tc.Function.Name]
			var outStr string
			if !ok {
				outStr = `{"error":"tool not permitted (read-only allowlist)"}`
			} else {
				args := json.RawMessage(tc.Function.Arguments)
				if len(bytes.TrimSpace(args)) == 0 {
					args = json.RawMessage(`{}`)
				}
				res, err := tool.Run(ctx, args)
				if err != nil {
					b, _ := json.Marshal(map[string]string{"error": err.Error()})
					outStr = string(b)
				} else {
					b, _ := json.Marshal(res)
					outStr = string(b)
				}
			}
			trace = append(trace, Step{
				Step:   step,
				Tool:   tc.Function.Name,
				Args:   clip(tc.Function.Arguments, 180),
				Result: clip(outStr, 300),
			})
			msgs = append(msgs, chatMsg{
				Role:       "tool",
				ToolCallID: tc.ID,
				Content:    outStr,
			})
		}
	}
	return "", trace, ErrMaxStepsExceeded
}

func stripFences(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "```json")
	s = strings.TrimPrefix(s, "```")
	s = strings.TrimSuffix(s, "```")
	return strings.TrimSpace(s)
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
