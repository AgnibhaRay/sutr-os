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
