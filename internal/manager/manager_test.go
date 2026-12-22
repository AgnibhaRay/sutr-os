package manager

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/harness"
	"github.com/AryaMajumder38/kedon-agent/internal/workflow"
)

type mockDispatcher struct {
	mu          sync.Mutex
	orders      []domain.OrderInput
	purchases   []workflow.PurchaseInput
	reassigned  []domain.ReassignLotRequest
	supervisors []workflow.SupervisorEvent
}

func (m *mockDispatcher) StartOrder(_ context.Context, _ string, in domain.OrderInput) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.orders = append(m.orders, in)
	return nil
}

func (m *mockDispatcher) StartPurchase(_ context.Context, _ string, in workflow.PurchaseInput) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.purchases = append(m.purchases, in)
	return nil
}

func (m *mockDispatcher) SignalReassignLot(_ context.Context, _ string, req domain.ReassignLotRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reassigned = append(m.reassigned, req)
	return nil
}

func (m *mockDispatcher) TriggerSupervisor(_ context.Context, _ string, ev workflow.SupervisorEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.supervisors = append(m.supervisors, ev)
	return nil
}

func TestClassifyDirective_SeparatesActionsFromReadOnlyQueries(t *testing.T) {
	cases := map[string]string{
		"Take an order for Zara India: 150 kurtas at ₹480 in 30 days":      DirectiveCreateOrder,
		"Take an order for Fabindia: 200 cotton kurtas at ₹500 in 30 days": DirectiveCreateOrder,
		"Order 400m of cambric-ivory fabric":                               DirectiveProcureStock,
		"Restock cotton-printed 300 m":                                     DirectiveProcureStock,
		"Reassign lot M0054 to Nasreen":                                    DirectiveReassignLot,
		"Run full company health check & fix bottlenecks":                  DirectiveCompanyBrief,
		"A buyer wants 2,000 kurtas in 45 days. Can we take it?":           DirectiveQuery,
		"Can we order cotton?":                                             DirectiveQuery,
		"Should we reassign lot M0051 to Nasreen?":                         DirectiveQuery,
		"Where am I losing money?":                                         DirectiveQuery,
		"कल का प्लान बना दो":                                               DirectiveQuery,
	}
	for prompt, want := range cases {
		if got := ClassifyDirective(prompt); got != want {
			t.Errorf("ClassifyDirective(%q) = %s, want %s", prompt, got, want)
		}
	}
}

func TestManager_FailClosedOnEmptySenderRole(t *testing.T) {
	disp := &mockDispatcher{}
	mgr := New(nil, nil, disp, nil)
	_, err := mgr.Direct(context.Background(), DirectiveRequest{
		TenantID: "t1", SenderRole: "", Prompt: "Order 400m of cambric-ivory fabric",
	})
	if !errors.Is(err, harness.ErrForbidden) {
		t.Fatalf("empty sender_role must fail closed with ErrForbidden, got %v", err)
	}
	if len(disp.purchases) != 0 {
		t.Fatal("fail-closed manager must not dispatch workflows")
	}
}

func TestManager_RBACBlocksKarigarFromCompanyDirectives(t *testing.T) {
	disp := &mockDispatcher{}
	mgr := New(nil, nil, disp, nil)

	blocked := []string{
		"Take an order for Zara India: 150 kurtas at ₹480 in 30 days",
		"Order 400m of cambric-ivory fabric",
		"Reassign lot M0054 to Nasreen",
		"Run full company health check",
		"Where am I losing money?",
	}
	for _, p := range blocked {
		_, err := mgr.Direct(context.Background(), DirectiveRequest{TenantID: "t1", SenderRole: "karigar", Prompt: p})
		if !errors.Is(err, harness.ErrForbidden) {
			t.Errorf("karigar must be blocked on %q, got err=%v", p, err)
		}
	}
	if len(disp.purchases) != 0 || len(disp.orders) != 0 {
		t.Fatal("blocked karigar must never dispatch workflows")
	}

	// Karigar IS still allowed on read-only stock checks.
	resp, err := mgr.Direct(context.Background(), DirectiveRequest{TenantID: "t1", SenderRole: "karigar", Prompt: "How much fabric is in stock?"})
	if err != nil || resp.Mode != "query" || resp.Harness != "stock_warehouse" {
		t.Fatalf("expected stock_warehouse query for karigar, got %+v %v", resp, err)
	}
}

func TestManager_ProcureAndBriefOrchestrateMultipleAgents(t *testing.T) {
	disp := &mockDispatcher{}
	mgr := New(nil, nil, disp, nil)

	resp, err := mgr.Direct(context.Background(), DirectiveRequest{
		TenantID: "t1", SenderRole: "owner", Prompt: "Order 450m of cotton-printed fabric",
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Mode != "action" || resp.Directive != DirectiveProcureStock || !resp.Verified {
		t.Fatalf("unexpected procure response: %+v", resp)
	}
	if len(disp.purchases) != 1 || disp.purchases[0].SKU != "cotton-printed" || disp.purchases[0].Meters != 450 {
		t.Fatalf("expected PurchaseWorkflow dispatched for 450m cotton-printed, got %+v", disp.purchases)
	}
	if len(resp.Handoffs) < 2 {
		t.Fatalf("expected manager->fabric->purchase handoffs, got %+v", resp.Handoffs)
	}

	brief, err := mgr.Direct(context.Background(), DirectiveRequest{
		TenantID: "t1", SenderRole: "owner", Prompt: "Run full company health check & fix bottlenecks",
	})
	if err != nil {
		t.Fatal(err)
	}
	if brief.Directive != DirectiveCompanyBrief || len(brief.Handoffs) < 3 || len(disp.supervisors) != 1 {
		t.Fatalf("expected cross-department brief + supervisor trigger, got %+v %+v", brief, disp.supervisors)
	}
	if !strings.Contains(brief.Answer, "Company health check complete") {
		t.Fatalf("unexpected brief answer: %q", brief.Answer)
	}
}
