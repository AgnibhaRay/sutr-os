package api

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func signBody(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestServer_APIKeyAuthEnforcedWhenConfigured(t *testing.T) {
	srv := NewServer(Options{APIKey: "secret-token-123"})
	h := srv.Routes()

	// Missing auth header -> 401.
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/ask", strings.NewReader(`{"prompt":"How much fabric is in stock?","sender_role":"owner"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer token, got %d", rec.Code)
	}

	// Wrong token -> 401.
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/ask", strings.NewReader(`{"prompt":"How much fabric is in stock?","sender_role":"owner"}`))
	req.Header.Set("Authorization", "Bearer wrong")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong Bearer token, got %d", rec.Code)
	}

	// Valid token -> passes auth (200 on stock_warehouse harness with nil store).
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/ask", strings.NewReader(`{"prompt":"How much fabric is in stock?","sender_role":"owner"}`))
	req.Header.Set("Authorization", "Bearer secret-token-123")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid Bearer token, got %d body=%s", rec.Code, rec.Body.String())
	}

	// Fail-closed RBAC: empty sender_role with valid API key still gets 403.
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/ask", strings.NewReader(`{"prompt":"Where am I losing money?"}`))
	req.Header.Set("Authorization", "Bearer secret-token-123")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for empty sender_role, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestServer_InboxWebhookHMACAndBodyCap(t *testing.T) {
	srv := NewServer(Options{WebhookSecret: "wa-hmac-secret"})
	h := srv.Routes()

	body := []byte(`{"sender":"Rafiq","text":""}`)

	// Missing signature -> 401.
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/inbox", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without webhook HMAC, got %d", rec.Code)
	}

	// Valid HMAC -> passes auth and hits validation (400 text is required).
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/inbox", bytes.NewReader(body))
	req.Header.Set("X-Hub-Signature-256", signBody(body, "wa-hmac-secret"))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 after valid HMAC on empty text, got %d body=%s", rec.Code, rec.Body.String())
	}

	// Oversized payload (>1 MiB) -> 413 Request Entity Too Large.
	huge := bytes.Repeat([]byte("x"), maxRequestBodyBytes+512)
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/inbox", bytes.NewReader(huge))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for >1 MiB body, got %d", rec.Code)
	}
}

func TestServer_ResolveRejectsNegativeCorrection(t *testing.T) {
	srv := NewServer(Options{})
	h := srv.Routes()

	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/escalations/esc1/resolve",
		strings.NewReader(`{"decision":"CONFIRM","correction":{"returned_units":-10}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for negative correction units, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestServer_AutonomousAgentEndpointEnforcesFailClosedRBAC(t *testing.T) {
	srv := NewServer(Options{})
	h := srv.Routes()

	// Empty sender_role -> 403 fail-closed.
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/agents/run",
		strings.NewReader(`{"agent":"manager","goal":"Audit factory stock"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for empty sender_role, got %d body=%s", rec.Code, rec.Body.String())
	}

	// Karigar -> 403.
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/agents/run",
		strings.NewReader(`{"agent":"ops","sender_role":"karigar","goal":"Reassign lot"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for karigar launching autonomous agent, got %d body=%s", rec.Code, rec.Body.String())
	}

	// Unknown agent persona -> 400.
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/t1/agents/run",
		strings.NewReader(`{"agent":"rogue_bot","sender_role":"owner","goal":"Do stuff"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown agent persona, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestDDQ6_ScopedAuthTokensTenantAndServerBoundRole(t *testing.T) {
	tenantA := "11111111-1111-1111-1111-111111111111"
	tenantB := "22222222-2222-2222-2222-222222222222"
	tokens := ParseAuthTokens("tok-karigar:" + tenantA + ":karigar,tok-owner:" + tenantA + ":owner")
	srv := NewServer(Options{AuthTokens: tokens, RequireAuth: true})
	h := srv.Routes()

	// 1. Missing token -> 401 fail-closed.
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/"+tenantA+"/ask",
		strings.NewReader(`{"prompt":"How much fabric is in stock?","sender_role":"owner"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 2. Karigar token spoofing sender_role:"owner" in body MUST be denied 403 on finance audit & mutating routes!
	spoofRoutes := []struct {
		path string
		body string
	}{
		{"/v1/tenants/" + tenantA + "/ask", `{"prompt":"Where am I losing money?","sender_role":"owner"}`},
		{"/v1/tenants/" + tenantA + "/agents/run", `{"agent":"manager","sender_role":"owner","goal":"Audit"}`},
		{"/v1/tenants/" + tenantA + "/orders", `{"buyer_name":"X","item_name":"kurtas","quantity":10,"unit_price_rupees":500,"due_in_days":10,"sender_role":"owner"}`},
		{"/v1/tenants/" + tenantA + "/orders/o1/cancel", `{"reason":"test","sender_role":"owner"}`},
		{"/v1/tenants/" + tenantA + "/stock/cambric-ivory/restock", `{"meters":100,"sender_role":"owner"}`},
		{"/v1/tenants/" + tenantA + "/supervisor/trigger", `{"kind":"standup","sender_role":"owner"}`},
		{"/v1/tenants/" + tenantA + "/escalations/e1/resolve", `{"decision":"approve","sender_role":"owner"}`},
	}
	for _, tc := range spoofRoutes {
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer tok-karigar")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("route %s: karigar spoofing owner must get 403, got %d body=%s", tc.path, rec.Code, rec.Body.String())
		}
	}

	// 3. Tenant A owner token hitting Tenant B -> 403 cross-tenant access denied!
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/"+tenantB+"/ask",
		strings.NewReader(`{"prompt":"How much fabric is in stock?"}`))
	req.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant denial, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 4. Auth enabled without WebhookSecret must NOT leave /inbox open to anonymous callers!
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/"+tenantA+"/inbox",
		strings.NewReader(`{"sender":"Rafiq","text":"hello"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unsigned /inbox when auth is enabled, got %d", rec.Code)
	}

	// 5. Bounded order quantity check (rejects 1,000,000,000-piece order with 400).
	req = httptest.NewRequest(http.MethodPost, "/v1/tenants/"+tenantA+"/orders",
		strings.NewReader(`{"buyer_name":"X","item_name":"kurtas","quantity":1000000000,"unit_price_rupees":500,"due_in_days":10}`))
	req.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for 1B piece order, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 6. Consoles send Content-Security-Policy header.
	for _, p := range []string{"/", "/agents"} {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Header().Get("Content-Security-Policy") == "" {
			t.Fatalf("GET %s missing Content-Security-Policy header", p)
		}
	}
}

func TestDDQ7_RandomRunIDsNeverCollide(t *testing.T) {
	seen := make(map[string]struct{}, 500)
	for i := 0; i < 500; i++ {
		id := newRandomID()
		if len(id) != 32 {
			t.Fatalf("unexpected random id length: %q", id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate random run id generated: %s", id)
		}
		seen[id] = struct{}{}
	}
}
