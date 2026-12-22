// Package api is the HTTP edge: order intake, the WhatsApp-style inbox webhook,
// owner one-tap decisions, and the live console.
package api

import (
	"context"
	"crypto/sha1"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/harness"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/manager"
	"github.com/AryaMajumder38/kedon-agent/internal/workflow"
)

//go:embed console.html
var consoleFS embed.FS

// Server wires HTTP to the ledger and Temporal.
type Server struct {
	Store     *ledger.Store
	Temporal  client.Client
	TaskQueue string
	Harness   *harness.Engine
	Manager   *manager.Manager
}

func (s *Server) taskQueue() string {
	if s.TaskQueue != "" {
		return s.TaskQueue
	}
	return workflow.TaskQueue
}

// Routes returns the HTTP handler.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		b, _ := consoleFS.ReadFile("console.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"ok": "true"}) })
	mux.HandleFunc("GET /v1/tenants/{tenant}/dashboard", s.dashboard)
	mux.HandleFunc("GET /v1/tenants/{tenant}/stock", s.listStock)
	mux.HandleFunc("POST /v1/tenants/{tenant}/stock/{sku}/restock", s.restock)
	mux.HandleFunc("GET /v1/tenants/{tenant}/memories", s.listMemories)
	mux.HandleFunc("POST /v1/tenants/{tenant}/supervisor/trigger", s.triggerSupervisor)
	mux.HandleFunc("POST /v1/tenants/{tenant}/ask", s.ask)
	mux.HandleFunc("POST /v1/tenants/{tenant}/manage", s.manage)
	mux.HandleFunc("GET /v1/tenants/{tenant}/context", s.listContext)
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-messages", s.listAgentMessages)
	mux.HandleFunc("GET /v1/tenants/{tenant}/purchase-orders", s.listPurchaseOrders)
	mux.HandleFunc("GET /v1/tenants/{tenant}/harness/runs", s.listHarnessRuns)
	mux.HandleFunc("POST /v1/tenants/{tenant}/orders", s.createOrder)
	mux.HandleFunc("GET /v1/tenants/{tenant}/orders/{order}", s.getOrder)
	mux.HandleFunc("POST /v1/tenants/{tenant}/orders/{order}/cancel", s.cancelOrder)
	mux.HandleFunc("POST /v1/tenants/{tenant}/inbox", s.inbox)
	mux.HandleFunc("GET /v1/tenants/{tenant}/escalations", s.listEscalations)
	mux.HandleFunc("POST /v1/tenants/{tenant}/escalations/{id}/resolve", s.resolve)
	return logRequests(mux)
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	d, err := s.Store.Dashboard(r.Context(), r.PathValue("tenant"))
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown tenant")
		return
	}
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, d)
}

type createOrderReq struct {
	BuyerName       string  `json:"buyer_name"`
	BuyerPhone      string  `json:"buyer_phone"`
	ItemName        string  `json:"item_name"`
	FabricSKU       string  `json:"fabric_sku"`
	Quantity        int     `json:"quantity"`
	UnitPriceRupees float64 `json:"unit_price_rupees"`
	DueInDays       int     `json:"due_in_days"`
}

func (s *Server) createOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req createOrderReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, "bad json: "+err.Error())
		return
	}
	if req.BuyerName == "" || req.ItemName == "" || req.Quantity <= 0 || req.UnitPriceRupees <= 0 || req.DueInDays <= 0 {
		writeErr(w, 400, "buyer_name, item_name, quantity, unit_price_rupees and due_in_days are required")
		return
	}
	t, err := s.Store.GetTenant(ctx, r.PathValue("tenant"))
	if err != nil {
		writeErr(w, 404, "unknown tenant")
		return
	}
	due := time.Now().Add(t.Policy.Days(req.DueInDays))
	o, err := s.Store.CreateOrder(ctx, ledger.NewOrder{TenantID: t.ID, BuyerName: req.BuyerName, BuyerPhone: req.BuyerPhone,
		ItemName: req.ItemName, FabricSKU: req.FabricSKU, Quantity: req.Quantity, UnitPricePaise: int64(req.UnitPriceRupees * 100), DueDate: due})
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	in := domain.OrderInput{TenantID: t.ID, OrderID: o.ID, OrderCode: o.Code, BuyerName: o.BuyerName, BuyerPhone: o.BuyerPhone,
		ItemName: o.ItemName, FabricSKU: o.FabricSKU, Quantity: o.Quantity, UnitPricePaise: o.UnitPricePaise, DueDate: o.DueDate, Policy: t.Policy}
	if _, err := s.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: o.WorkflowID, TaskQueue: s.taskQueue(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, workflow.OrderWorkflow, in); err != nil {
		writeErr(w, 502, "start order agent: "+err.Error())
		return
	}
	writeJSON(w, 201, o)
}

func (s *Server) cancelOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	o, err := s.Store.GetOrder(ctx, r.PathValue("tenant"), r.PathValue("order"))
	if err != nil {
		writeErr(w, 404, "unknown order")
		return
	}
	var req struct {
		Reason string `json:"reason"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Reason == "" {
		req.Reason = "cancelled by owner"
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Temporal.SignalWorkflow(sctx, o.WorkflowID, "", workflow.SignalCancelOrder, req.Reason); err != nil {
		writeErr(w, 502, "cancel signal failed: "+err.Error())
		return
	}
	writeJSON(w, 202, map[string]string{"status": "cancelling", "order_code": o.Code})
}

func (s *Server) manage(w http.ResponseWriter, r *http.Request) {
	if s.Manager == nil {
		s.Manager = manager.New(s.Store, s.Harness, &manager.TemporalDispatcher{Client: s.Temporal, TaskQueue: s.taskQueue()}, nil)
	}
	var req struct {
		Prompt     string `json:"prompt"`
		SenderRole string `json:"sender_role"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, 400, "prompt is required")
		return
	}
	resp, err := s.Manager.Direct(r.Context(), manager.DirectiveRequest{
		TenantID:   r.PathValue("tenant"),
		SenderRole: req.SenderRole,
		Prompt:     req.Prompt,
	})
	if errors.Is(err, harness.ErrForbidden) {
		writeErr(w, 403, err.Error())
		return
	}
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) listContext(w http.ResponseWriter, r *http.Request) {
	entries, err := s.Store.ReadSharedContext(r.Context(), r.PathValue("tenant"), nil, 30)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, entries)
}

func (s *Server) listAgentMessages(w http.ResponseWriter, r *http.Request) {
	msgs, err := s.Store.ListAgentMessages(r.Context(), r.PathValue("tenant"), r.URL.Query().Get("thread_id"), 40)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, msgs)
}

func (s *Server) listPurchaseOrders(w http.ResponseWriter, r *http.Request) {
	pos, err := s.Store.ListPurchaseOrders(r.Context(), r.PathValue("tenant"), 20)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, pos)
}

func (s *Server) ask(w http.ResponseWriter, r *http.Request) {
	if s.Harness == nil {
		s.Harness = harness.NewEngine(s.Store, nil)
	}
	var req struct {
		Prompt     string `json:"prompt"`
		SenderRole string `json:"sender_role"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, 400, "prompt is required")
		return
	}
	resp, err := s.Harness.Ask(r.Context(), harness.AskRequest{
		TenantID:   r.PathValue("tenant"),
		SenderRole: req.SenderRole,
		Prompt:     req.Prompt,
	})
	if errors.Is(err, harness.ErrForbidden) {
		writeErr(w, 403, err.Error())
		return
	}
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) listHarnessRuns(w http.ResponseWriter, r *http.Request) {
	runs, err := s.Store.ListHarnessRuns(r.Context(), r.PathValue("tenant"), 20)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, runs)
}

func (s *Server) listMemories(w http.ResponseWriter, r *http.Request) {
	mems, err := s.Store.RecallMemories(r.Context(), r.PathValue("tenant"),
		r.URL.Query().Get("entity_type"), r.URL.Query().Get("entity_id"), 30)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, mems)
}

// triggerSupervisor signals (and starts if needed) the permanent FactorySupervisorWorkflow.
func (s *Server) triggerSupervisor(w http.ResponseWriter, r *http.Request) {
	tenant := r.PathValue("tenant")
	var req struct {
		Kind string `json:"kind"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, "bad json")
		return
	}
	if !slices.Contains([]string{"standup", "stock_audit", "quality_audit", "invoice_chase"}, req.Kind) {
		writeErr(w, 400, "kind must be standup, stock_audit, quality_audit, or invoice_chase")
		return
	}
	ev := workflow.SupervisorEvent{
		Kind: req.Kind,
		Key:  fmt.Sprintf("manual:%s:%d", req.Kind, time.Now().UnixNano()),
	}
	sctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	_, err := s.Temporal.SignalWithStartWorkflow(sctx,
		workflow.SupervisorWorkflowID(tenant),
		workflow.SignalSupervisorEvent, ev,
		client.StartWorkflowOptions{
			ID:                    workflow.SupervisorWorkflowID(tenant),
			TaskQueue:             s.taskQueue(),
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		},
		workflow.FactorySupervisorWorkflow,
		workflow.SupervisorState{TenantID: tenant},
	)
	if err != nil {
		writeErr(w, 502, "supervisor signal failed: "+err.Error())
		return
	}
	writeJSON(w, 202, map[string]string{"status": "triggered", "kind": req.Kind})
}

func (s *Server) listStock(w http.ResponseWriter, r *http.Request) {
	items, err := s.Store.ListStock(r.Context(), r.PathValue("tenant"))
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, items)
}

func (s *Server) restock(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Meters float64 `json:"meters"`
		Key    string  `json:"idempotency_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Meters <= 0 {
		writeErr(w, 400, "meters > 0 required")
		return
	}
	if req.Key == "" {
		req.Key = fmt.Sprintf("manual-restock:%s:%d", r.PathValue("sku"), time.Now().UnixNano())
	}
	avail, err := s.Store.RestockFabric(r.Context(), ledger.StockIntent{
		TenantID: r.PathValue("tenant"), SKU: r.PathValue("sku"), Meters: req.Meters, IdempotencyKey: req.Key,
	})
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"sku": r.PathValue("sku"), "available_meters": avail})
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	o, err := s.Store.GetOrder(ctx, r.PathValue("tenant"), r.PathValue("order"))
	if err != nil {
		writeErr(w, 404, "unknown order")
		return
	}
	resp := map[string]any{"order": o}
	if v, err := s.Temporal.QueryWorkflow(ctx, o.WorkflowID, "", workflow.QueryState); err == nil {
		var st workflow.OrderState
		if v.Get(&st) == nil {
			resp["live"] = st
		}
	}
	writeJSON(w, 200, resp)
}

type inboxReq struct {
	ExternalID string `json:"external_id"`
	Sender     string `json:"sender"`
	Text       string `json:"text"`
}

// inbox is the WhatsApp webhook. Message ID = workflow ID: duplicates are free no-ops.
func (s *Server) inbox(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tenant := r.PathValue("tenant")
	var req inboxReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Text) == "" {
		writeErr(w, 400, "text is required")
		return
	}
	if req.ExternalID == "" {
		h := sha1.Sum([]byte(fmt.Sprintf("%s|%s|%d", req.Sender, req.Text, time.Now().UnixNano())))
		req.ExternalID = "wa-" + hex.EncodeToString(h[:6])
	}
	if req.Sender == "" {
		req.Sender = "unknown"
	}
	_, fresh, err := s.Store.SaveInbox(ctx, tenant, req.ExternalID, req.Sender, req.Text)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if !fresh {
		writeJSON(w, 200, map[string]any{"external_id": req.ExternalID, "duplicate": true})
		return
	}
	run, err := s.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: "inbox:" + tenant + ":" + req.ExternalID, TaskQueue: s.taskQueue(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, workflow.InboxWorkflow, activities.ExtractInput{TenantID: tenant, ExternalID: req.ExternalID, Sender: req.Sender, Text: req.Text})
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		writeJSON(w, 200, map[string]any{"external_id": req.ExternalID, "duplicate": true})
		return
	}
	if err != nil {
		writeErr(w, 502, err.Error())
		return
	}
	writeJSON(w, 202, map[string]any{"external_id": req.ExternalID, "workflow_id": run.GetID()})
}

func (s *Server) listEscalations(w http.ResponseWriter, r *http.Request) {
	list, err := s.Store.ListEscalations(r.Context(), r.PathValue("tenant"), r.URL.Query().Get("all") == "")
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, list)
}

type resolveReq struct {
	Decision   string            `json:"decision"`
	Note       string            `json:"note"`
	Correction *domain.LotReturn `json:"correction,omitempty"`
}

// resolve is the owner's one tap. Signal first, then mark resolved: if the
// signal fails the question stays open and can be tapped again.
func (s *Server) resolve(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tenant, id := r.PathValue("tenant"), r.PathValue("id")
	var req resolveReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, 400, "bad json")
		return
	}
	e, err := s.Store.GetEscalation(ctx, tenant, id)
	if err != nil {
		writeErr(w, 404, "unknown escalation")
		return
	}
	if e.Status != "OPEN" {
		writeErr(w, 409, "already resolved: "+e.Decision)
		return
	}
	if !slices.Contains(e.Options, req.Decision) {
		writeErr(w, 400, "decision must be one of "+strings.Join(e.Options, ", "))
		return
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Temporal.SignalWorkflow(sctx, e.WorkflowID, "", workflow.SignalOwnerDecision, domain.OwnerDecision{
		EscalationID: e.ID, Decision: req.Decision, Note: req.Note, Correction: req.Correction,
	}); err != nil {
		writeErr(w, 502, "agent unreachable: "+err.Error())
		return
	}
	if err := s.Store.ResolveEscalation(ctx, tenant, id, req.Decision, req.Note); err != nil && !errors.Is(err, ledger.ErrAlreadyResolved) {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "resolved", "decision": req.Decision})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		h.ServeHTTP(w, r)
		if r.Method != http.MethodGet {
			slog.Info("http", "method", r.Method, "path", r.URL.Path, "took", time.Since(start).Round(time.Millisecond))
		}
	})
}
