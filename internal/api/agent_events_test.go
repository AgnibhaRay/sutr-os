package api

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

func TestBuildAgentEvents_FullLifecycle(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	sess := ledger.AgentSession{
		WorkflowID:     "agent:t1:manager:wf-1",
		TenantID:       "t1",
		AgentName:      domain.AgentSupervisor,
		Goal:           "Audit stock and split late lot M0051",
		SenderRole:     "owner",
		TaintLevel:     policy.TaintTrusted,
		Status:         "COMPLETED",
		Turns:          3,
		TotalTokens:    12500,
		WritesExecuted: 2,
		FinalSummary:   "Stock replenished and M0051 split to Salma.",
		CreatedAt:      t0,
		UpdatedAt:      t0.Add(20 * time.Second),
	}
	child := ledger.AgentSession{
		WorkflowID:       "agent:t1:ops:child-1",
		TenantID:         "t1",
		AgentName:        domain.AgentOps,
		ParentWorkflowID: sess.WorkflowID,
		DelegationDepth:  1,
		TaintLevel:       policy.TaintUntrustedExternal,
		Status:           "COMPLETED",
		Turns:            2,
		TotalTokens:      4200,
		WritesExecuted:   1,
		FinalSummary:     "Split M0051 to Salma.",
		CreatedAt:        t0.Add(6 * time.Second),
		UpdatedAt:        t0.Add(11 * time.Second),
	}
	turns := []ledger.AgentTurn{
		{
			TurnNo: 1, Role: "assistant", Tokens: 4000, CreatedAt: t0.Add(2 * time.Second),
			ToolCallsJSON: json.RawMessage(`[{"id":"tc1","name":"split_lot_cas","args":{"lot_code":"M0051","to_karigar":"Bablu"}}]`),
		},
		{
			TurnNo: 1, Role: "tool", ToolCallID: "tc1", ToolName: "split_lot_cas", CreatedAt: t0.Add(3 * time.Second),
			Content: `{"status":"DENY_REPLAN","error_code":"KARIGAR_REWORK_TOO_HIGH","message":"Bablu rework 75% exceeds 10% cap"}`,
		},
		{
			TurnNo: 2, Role: "assistant", Tokens: 4500, CreatedAt: t0.Add(5 * time.Second),
			ToolCallsJSON: json.RawMessage(`[{"id":"tc2","name":"delegate_to_agent","args":{"target_agent":"ops"}}]`),
		},
		{
			TurnNo: 2, Role: "tool", ToolCallID: "tc2", ToolName: "delegate_to_agent", CreatedAt: t0.Add(12 * time.Second),
			Content: `{"workflow_id":"agent:t1:ops:child-1","agent_name":"ops","status":"COMPLETED"}`,
		},
		{
			TurnNo: 3, Role: "assistant", Tokens: 4000, CreatedAt: t0.Add(15 * time.Second),
			Content: "All work finished cleanly.",
		},
	}
	execs := []ledger.ToolExecution{
		{
			TurnNo: 1, ToolCallID: "tc1", ToolName: "split_lot_cas",
			RiskTier: policy.Tier1AutoWrite, PolicyVerdict: policy.VerdictDenyReplan,
			Status: "DENIED", IdempotencyKey: "tool:t1:tc1",
			ArgsJSON: json.RawMessage(`{"lot_code":"M0051","to_karigar":"Bablu"}`),
		},
	}
	escs := []ledger.Escalation{
		{
			ID: "esc-1", TenantID: "t1", WorkflowID: sess.WorkflowID, Agent: domain.AgentSupervisor,
			Kind: "agent_tool_approval", Question: "Approve 500m PO?", Options: []string{"approve", "reject"},
			Status: "RESOLVED", Decision: "reject", Note: "Keep PO under 30000 rupees",
			CreatedAt: t0.Add(13 * time.Second),
		},
	}

	events := BuildAgentEvents(sess, turns, execs, []ledger.AgentSession{child}, escs)
	if len(events) < 7 {
		t.Fatalf("expected >=7 structured events, got %d", len(events))
	}
	if events[0].Type != "session.started" {
		t.Fatalf("first event must be session.started, got %s", events[0].Type)
	}
	if events[len(events)-1].Type != "session.completed" {
		t.Fatalf("last event must be session.completed, got %s", events[len(events)-1].Type)
	}

	var sawFeedback, sawSubAgent, sawApproval bool
	for _, ev := range events {
		switch ev.Type {
		case "policy.feedback":
			if ev.PolicyVerdict == policy.VerdictDenyReplan {
				sawFeedback = true
			}
		case "subagent.delegated":
			if ev.SubAgent != nil && ev.SubAgent.WorkflowID == child.WorkflowID && ev.SubAgent.TaintLevel == policy.TaintUntrustedExternal {
				sawSubAgent = true
			}
		case "tool.approval_resolved":
			if ev.TurnNo != 2 {
				t.Fatalf("expected escalation at t0+13s (before turn 3 at t0+15s) to map to TurnNo 2, got %d", ev.TurnNo)
			}
			if ev.Escalation != nil && ev.Escalation.Decision == "reject" && strings.Contains(ev.Escalation.Note, "30000") {
				sawApproval = true
			}
		}
	}
	if !sawFeedback {
		t.Fatal("missing policy.feedback DENY_REPLAN event")
	}
	if !sawSubAgent {
		t.Fatal("missing linked subagent.delegated event with child session metadata")
	}
	if !sawApproval {
		t.Fatal("missing tool.approval_resolved event with owner decision & note")
	}
}

func TestAgentsHTML_SecurityHeadersAndNoInnerHTML(t *testing.T) {
	srv := NewServer(Options{})
	h := srv.Routes()

	req := httptest.NewRequest(http.MethodGet, "/agents", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /agents expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing X-Content-Type-Options: nosniff")
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("missing X-Frame-Options: DENY")
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Agent Harness") || !strings.Contains(body, "EventSource") {
		t.Fatal("agents.html missing Agent Harness SSE shell")
	}
	if strings.Contains(body, "innerHTML") {
		t.Fatal("agents.html must not use dangerous innerHTML DOM sink")
	}
}

func TestAgentHarness_LivePostgresEndpointsAndSSE(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://kedon:kedon@127.0.0.1:5433/kedon?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := ledger.Open(ctx, dsn)
	if err != nil {
		t.Skipf("postgres unavailable for live API test: %v", err)
	}
	defer st.Close()

	tenant := "11111111-1111-1111-1111-111111111111"
	wfID := "agent:" + tenant + ":manager:sse-test-" + time.Now().Format("150405.000000")
	childWF := "agent:" + tenant + ":ops:sse-child-" + time.Now().Format("150405.000000")

	if err := st.UpsertAgentSession(ctx, ledger.AgentSession{
		WorkflowID: wfID, TenantID: tenant, AgentName: domain.AgentSupervisor,
		Goal: "SSE UI verification mission", SenderRole: "owner", TaintLevel: policy.TaintTrusted,
		Status: "COMPLETED", Turns: 2, TotalTokens: 3210, WritesExecuted: 1, FinalSummary: "Verified live SSE.",
	}); err != nil {
		t.Fatalf("upsert parent session: %v", err)
	}
	if err := st.UpsertAgentSession(ctx, ledger.AgentSession{
		WorkflowID: childWF, TenantID: tenant, AgentName: domain.AgentOps,
		Goal: "Split lot for SSE test", SenderRole: "owner", ParentWorkflowID: wfID,
		DelegationDepth: 1, TaintLevel: policy.TaintTrusted, Status: "COMPLETED",
		Turns: 1, TotalTokens: 1100, WritesExecuted: 1, FinalSummary: "Child ops completed.",
	}); err != nil {
		t.Fatalf("upsert child session: %v", err)
	}
	_ = st.AppendAgentTurn(ctx, ledger.AgentTurn{
		TenantID: tenant, WorkflowID: wfID, TurnNo: 1, Role: "assistant",
		Content: "Delegating floor check to ops.", Tokens: 1500,
		ToolCallsJSON: json.RawMessage(`[{"id":"call-sse-1","name":"delegate_to_agent","args":{"target_agent":"ops"}}]`),
	})
	_ = st.AppendAgentTurn(ctx, ledger.AgentTurn{
		TenantID: tenant, WorkflowID: wfID, TurnNo: 1, Role: "tool",
		ToolCallID: "call-sse-1", ToolName: "delegate_to_agent",
		Content: `{"workflow_id":"` + childWF + `","agent_name":"ops","status":"COMPLETED"}`,
	})

	srv := NewServer(Options{Store: st})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// 1. Verify /agent-specs returns all 5 personas + tool-approval policies.
	resp, err := http.Get(ts.URL + "/v1/tenants/" + tenant + "/agent-specs")
	if err != nil {
		t.Fatalf("GET agent-specs: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("agent-specs status=%d", resp.StatusCode)
	}
	var specsResp struct {
		TenantName string           `json:"tenant_name"`
		Specs      []map[string]any `json:"specs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&specsResp); err != nil {
		t.Fatalf("decode agent-specs: %v", err)
	}
	if len(specsResp.Specs) != 5 {
		t.Fatalf("expected 5 agent specs, got %d", len(specsResp.Specs))
	}

	// 2. Verify /agent-sessions/{id}/events returns SessionBundle with linked sub-agent.
	evResp, err := http.Get(ts.URL + "/v1/tenants/" + tenant + "/agent-sessions/" + wfID + "/events")
	if err != nil {
		t.Fatalf("GET events: %v", err)
	}
	defer evResp.Body.Close()
	var bundle SessionBundle
	if err := json.NewDecoder(evResp.Body).Decode(&bundle); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	if bundle.Session.WorkflowID != wfID || len(bundle.Children) != 1 || bundle.Children[0].WorkflowID != childWF {
		t.Fatalf("unexpected bundle children: %+v", bundle.Children)
	}

	// 3. Verify real SSE stream /agent-sessions/{id}/stream emits initial snapshot event and closes cleanly.
	sctx, scancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer scancel()
	sreq, _ := http.NewRequestWithContext(sctx, http.MethodGet, ts.URL+"/v1/tenants/"+tenant+"/agent-sessions/"+wfID+"/stream", nil)
	sresp, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatalf("GET SSE stream: %v", err)
	}
	defer sresp.Body.Close()
	if ct := sresp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", ct)
	}
	sc := bufio.NewScanner(sresp.Body)
	var eventLine, dataLine string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "event: ") {
			eventLine = line
		} else if strings.HasPrefix(line, "data: ") {
			dataLine = line
			break
		}
	}
	scancel()
	if eventLine != "event: snapshot" || !strings.Contains(dataLine, wfID) {
		t.Fatalf("unexpected SSE frame: event=%q data=%q", eventLine, dataLine)
	}

	// 4. Verify fleet SSE stream /agent-stream emits initial fleet event cleanly.
	fctx, fcancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer fcancel()
	freq, _ := http.NewRequestWithContext(fctx, http.MethodGet, ts.URL+"/v1/tenants/"+tenant+"/agent-stream", nil)
	fresp, err := http.DefaultClient.Do(freq)
	if err != nil {
		t.Fatalf("GET fleet SSE stream: %v", err)
	}
	defer fresp.Body.Close()
	fsc := bufio.NewScanner(fresp.Body)
	var fevent, fdata string
	for fsc.Scan() {
		line := fsc.Text()
		if strings.HasPrefix(line, "event: ") {
			fevent = line
		} else if strings.HasPrefix(line, "data: ") {
			fdata = line
			break
		}
	}
	fcancel()
	if fevent != "event: fleet" || !strings.Contains(fdata, "Meena Garments") {
		t.Fatalf("unexpected fleet SSE frame: event=%q data=%q", fevent, fdata)
	}
}
