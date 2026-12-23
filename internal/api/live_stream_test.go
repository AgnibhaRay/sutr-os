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

	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

func TestLiveHTML_SecurityHeadersAndNoInnerHTML(t *testing.T) {
	srv := NewServer(Options{})
	h := srv.Routes()

	req := httptest.NewRequest(http.MethodGet, "/live", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /live expected 200, got %d", rec.Code)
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
	if !strings.Contains(body, "live-stream") || !strings.Contains(body, "EventSource") {
		t.Fatal("live.html missing live SSE orchestration shell")
	}
	if strings.Contains(body, "innerHTML") {
		t.Fatal("live.html must not use dangerous innerHTML DOM sink")
	}
}

func TestLiveOrchestration_SnapshotAndSSE(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://kedon:kedon@127.0.0.1:5433/kedon?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	st, err := ledger.Open(ctx, dsn)
	if err != nil {
		t.Skipf("postgres unavailable for live orchestration test: %v", err)
	}
	defer st.Close()

	tenant := "11111111-1111-1111-1111-111111111111"
	srv := NewServer(Options{Store: st})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// 1. Verify /live-snapshot returns unified snapshot JSON.
	resp, err := http.Get(ts.URL + "/v1/tenants/" + tenant + "/live-snapshot")
	if err != nil {
		t.Fatalf("GET live-snapshot: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("live-snapshot status=%d", resp.StatusCode)
	}
	var snap LiveOrchestrationSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode live-snapshot: %v", err)
	}
	if snap.Dashboard.Tenant.ID != tenant {
		t.Fatalf("unexpected tenant in snapshot: %q", snap.Dashboard.Tenant.ID)
	}

	// 2. Verify /live-stream emits initial orchestration SSE frame cleanly.
	sctx, scancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer scancel()
	req, _ := http.NewRequestWithContext(sctx, http.MethodGet, ts.URL+"/v1/tenants/"+tenant+"/live-stream", nil)
	sresp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET live-stream: %v", err)
	}
	defer sresp.Body.Close()
	if ct := sresp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", ct)
	}
	sc := bufio.NewScanner(sresp.Body)
	buf := make([]byte, 0, 256*1024)
	sc.Buffer(buf, 2*1024*1024)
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
	if eventLine != "event: orchestration" || !strings.Contains(dataLine, "Meena Garments") {
		t.Fatalf("unexpected SSE frame: event=%q len(data)=%d", eventLine, len(dataLine))
	}
}
