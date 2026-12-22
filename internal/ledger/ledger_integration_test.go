package ledger_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AryaMajumder38/kedon-agent/internal/bank"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// Integration tests against the real Postgres from docker-compose.
// They prove the guarantees live in the DATABASE, not in hopeful Go code.

const demoTenant = "11111111-1111-1111-1111-111111111111"

func openStore(t *testing.T) *ledger.Store {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = "postgres://kedon:kedon@127.0.0.1:5433/kedon?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s, err := ledger.Open(ctx, url)
	if err != nil {
		t.Skipf("postgres not available (%v); run `make up`", err)
	}
	t.Cleanup(s.Close)
	return s
}

func fixtureLot(t *testing.T, s *ledger.Store) (ledger.Order, domain.LotAssignment) {
	t.Helper()
	ctx := context.Background()
	o, err := s.CreateOrder(ctx, ledger.NewOrder{TenantID: demoTenant, BuyerName: "Test Buyer", ItemName: "kurtas",
		Quantity: 100, UnitPricePaise: 45000, DueDate: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	cands, err := s.ListCandidates(ctx, demoTenant, "tailor")
	if err != nil || len(cands) == 0 {
		t.Fatalf("candidates: %v", err)
	}
	stage := domain.DefaultPolicy().Stages[1]
	plans := []domain.LotPlan{{Seq: 1, KarigarID: cands[0].ID, Name: cands[0].Name, Phone: cands[0].Phone, Units: 100, PiecesIn: 100}}
	ev := ledger.Event{TenantID: demoTenant, OrderID: o.ID, Agent: "test", Kind: "test", Message: "plan", DedupeKey: "test-plan:" + o.ID}
	lots, err := s.UpsertLots(ctx, demoTenant, o.ID, stage, plans, time.Now().Add(time.Hour), ev)
	if err != nil {
		t.Fatal(err)
	}
	// Activity retry: same plan again must return the SAME lot, not a new one.
	again, err := s.UpsertLots(ctx, demoTenant, o.ID, stage, plans, time.Now().Add(time.Hour), ev)
	if err != nil || again[0].LotID != lots[0].LotID || again[0].LotCode != lots[0].LotCode {
		t.Fatalf("UpsertLots not idempotent: %v vs %v (%v)", lots, again, err)
	}
	return o, lots[0]
}

func TestReservePayment_ConcurrentWorkersOnlyOneWins(t *testing.T) {
	s := openStore(t)
	o, lot := fixtureLot(t, s)
	ctx := context.Background()

	const workers = 25
	var mu sync.Mutex
	outcomes := map[ledger.ReserveOutcome]int{}
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// 25 different bills for the same lot+stage arrive at the same instant.
			_, out, err := s.ReservePayment(ctx, ledger.PaymentIntent{TenantID: demoTenant, OrderID: o.ID, LotID: lot.LotID,
				KarigarID: lot.KarigarID, Stage: "stitching", AmountPaise: 7_000_00, IdempotencyKey: fmt.Sprintf("race:%s:%d", lot.LotID, i)})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			outcomes[out]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	if outcomes[ledger.ReserveCreated] != 1 || outcomes[ledger.ReserveDuplicate] != workers-1 {
		t.Fatalf("want exactly 1 CREATED and %d DUPLICATE, got %v", workers-1, outcomes)
	}

	// The winner's own retry is recognised as a resume, not a duplicate.
	var winnerKey string
	if err := s.Pool.QueryRow(ctx, `SELECT idempotency_key FROM payments WHERE lot_id = $1`, lot.LotID).Scan(&winnerKey); err != nil {
		t.Fatal(err)
	}
	_, out, err := s.ReservePayment(ctx, ledger.PaymentIntent{TenantID: demoTenant, OrderID: o.ID, LotID: lot.LotID,
		KarigarID: lot.KarigarID, Stage: "stitching", AmountPaise: 7_000_00, IdempotencyKey: winnerKey})
	if err != nil || out != ledger.ReserveResumed {
		t.Fatalf("retry with same key should RESUME, got %v %v", out, err)
	}
}

func TestBank_SameKeyNeverMovesMoneyTwice(t *testing.T) {
	s := openStore(t)
	g := &bank.MockGateway{Pool: s.Pool}
	ctx := context.Background()
	key := fmt.Sprintf("test-transfer:%d", time.Now().UnixNano())
	req := bank.TransferRequest{IdempotencyKey: key, Beneficiary: "Maa Tara Dyeing", AmountPaise: 12_160_00, Narration: "test"}

	first, err := g.Transfer(ctx, req)
	if err != nil || first.Replayed {
		t.Fatalf("first transfer: %+v %v", first, err)
	}
	// Worker crashed before recording the result; Temporal retries the activity.
	second, err := g.Transfer(ctx, req)
	if err != nil || !second.Replayed || second.BankRef != first.BankRef {
		t.Fatalf("retry must replay the original transfer: %+v %v", second, err)
	}
	var n int
	_ = s.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM mockbank.transfers WHERE idempotency_key = $1`, key).Scan(&n)
	if n != 1 {
		t.Fatalf("money moved %d times", n)
	}
	req.AmountPaise++
	if _, err := g.Transfer(ctx, req); err != bank.ErrKeyReuse {
		t.Fatalf("same key with a different amount must be refused, got %v", err)
	}
}

func TestMaterialLedger_IsAppendOnlyAndIdempotent(t *testing.T) {
	s := openStore(t)
	o, lot := fixtureLot(t, s)
	ctx := context.Background()
	m := ledger.Movement{TenantID: demoTenant, OrderID: o.ID, LotID: lot.LotID, KarigarID: lot.KarigarID, Direction: domain.MoveIssue,
		Unit: domain.UnitPieces, Quantity: 100, Source: "test", Confidence: 1, IdempotencyKey: "test-issue:" + lot.LotID}

	n1, err := s.RecordMovements(ctx, []ledger.Movement{m}, nil, nil)
	if err != nil || n1 != 1 {
		t.Fatalf("first insert: %d %v", n1, err)
	}
	n2, err := s.RecordMovements(ctx, []ledger.Movement{m}, nil, nil) // duplicate webhook
	if err != nil || n2 != 0 {
		t.Fatalf("duplicate must be a no-op: %d %v", n2, err)
	}
	issued, _, _, err := s.LotBalance(ctx, demoTenant, lot.LotID)
	if err != nil || issued != 100 {
		t.Fatalf("balance = %v (%v), want 100", issued, err)
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE material_movements SET quantity = 1 WHERE lot_id = $1`, lot.LotID); err == nil {
		t.Fatal("UPDATE on the material ledger must be refused by the database")
	}
	if _, err := s.Pool.Exec(ctx, `DELETE FROM material_movements WHERE lot_id = $1`, lot.LotID); err == nil {
		t.Fatal("DELETE on the material ledger must be refused by the database")
	}
}

func TestReserveStock_ConcurrentOrdersNeverOversellAndSagaReleases(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	sku := fmt.Sprintf("red-cambric-%d", time.Now().UnixNano())
	if _, err := s.Pool.Exec(ctx, `INSERT INTO fabric_stock (tenant_id, sku, name, available_meters, reorder_point_meters)
		VALUES ($1, $2, 'Red Cambric Test Roll', 400.00, 150.00)`, demoTenant, sku); err != nil {
		t.Fatal(err)
	}

	// 25 concurrent orders all try to reserve 300m from a 400m roll at the same millisecond.
	const workers = 25
	var (
		mu       sync.Mutex
		reserved int
		short    int
		winner   string
		wg       sync.WaitGroup
	)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("reserve:%s:%d", sku, i)
			res, err := s.ReserveStock(ctx, ledger.StockIntent{
				TenantID: demoTenant, OrderCode: fmt.Sprintf("K-RACE-%d", i),
				SKU: sku, Meters: 300, IdempotencyKey: key,
			})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			if res.Reserved {
				reserved++
				winner = key
			} else {
				short++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	if reserved != 1 || short != workers-1 {
		t.Fatalf("want strictly 1 reservation and %d shortfalls, got reserved=%d short=%d", workers-1, reserved, short)
	}

	var avail, resv float64
	if err := s.Pool.QueryRow(ctx, `SELECT available_meters::float8, reserved_meters::float8 FROM fabric_stock
		WHERE tenant_id = $1 AND sku = $2`, demoTenant, sku).Scan(&avail, &resv); err != nil {
		t.Fatal(err)
	}
	if avail != 100 || resv != 300 {
		t.Fatalf("after race: available=%.2f reserved=%.2f, want 100/300", avail, resv)
	}

	// Idempotent retry on winner's key must NOT deduct again.
	again, err := s.ReserveStock(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku, Meters: 300, IdempotencyKey: winner})
	if err != nil || !again.Reserved || !again.AlreadyReserved {
		t.Fatalf("retry should be idempotent: %+v %v", again, err)
	}

	// Saga compensation: Buyer #1 cancels -> ReleaseStock returns 300m to warehouse.
	relKey := "release:" + winner
	released, err := s.ReleaseStock(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku, Meters: 300, IdempotencyKey: relKey}, winner)
	if err != nil || !released {
		t.Fatalf("saga release failed: released=%v err=%v", released, err)
	}
	// Duplicate release retry must be a no-op.
	releasedAgain, err := s.ReleaseStock(ctx, ledger.StockIntent{TenantID: demoTenant, SKU: sku, Meters: 300, IdempotencyKey: relKey}, winner)
	if err != nil || releasedAgain {
		t.Fatalf("duplicate release must be no-op: released=%v err=%v", releasedAgain, err)
	}

	if err := s.Pool.QueryRow(ctx, `SELECT available_meters::float8, reserved_meters::float8 FROM fabric_stock
		WHERE tenant_id = $1 AND sku = $2`, demoTenant, sku).Scan(&avail, &resv); err != nil {
		t.Fatal(err)
	}
	if avail != 400 || resv != 0 {
		t.Fatalf("after saga release: available=%.2f reserved=%.2f, want 400/0", avail, resv)
	}

	// stock_movements is strictly append-only.
	if _, err := s.Pool.Exec(ctx, `DELETE FROM stock_movements WHERE tenant_id = $1 AND sku = $2`, demoTenant, sku); err == nil {
		t.Fatal("DELETE on stock_movements must be refused by the database")
	}
}

func TestEpisodicMemory_UpsertDeduplicatesAndRecalls(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	entity := fmt.Sprintf("Karigar-%d", time.Now().UnixNano())
	mem := ledger.NewMemory{
		TenantID: demoTenant, EntityType: "karigar", EntityID: entity, EntityName: entity,
		Fact: "Often delays stitching before festival weeks.", FactHash: "festival-delay", Confidence: 0.85,
	}
	if err := s.Remember(ctx, mem); err != nil {
		t.Fatal(err)
	}
	mem.Confidence = 0.95
	if err := s.Remember(ctx, mem); err != nil {
		t.Fatal(err)
	}
	got, err := s.RecallMemories(ctx, demoTenant, "karigar", entity, 5)
	if err != nil || len(got) != 1 {
		t.Fatalf("expected 1 deduplicated memory, got %+v (%v)", got, err)
	}
	if got[0].Observations != 2 || got[0].Confidence < 0.95 {
		t.Fatalf("expected observations=2 confidence=0.95, got %+v", got[0])
	}
	snap, err := s.FactorySnapshot(ctx, demoTenant)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if len(snap.QualityAlerts) == 0 {
		t.Fatal("expected seeded Bablu quality alert in FactorySnapshot")
	}
}

func TestSharedContextAndAgentBusAndPurchaseOrders(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	scope := fmt.Sprintf("order:K-BUS-%d", time.Now().UnixNano())

	if err := s.PublishContext(ctx, ledger.UpsertContextInput{
		TenantID: demoTenant, Scope: scope, Key: "delay_alert", AuthorAgent: "work-order",
		Severity: "WARN", Summary: "Lot delayed by 1 day",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishContext(ctx, ledger.UpsertContextInput{
		TenantID: demoTenant, Scope: scope, Key: "delay_alert", AuthorAgent: "manager",
		Severity: "CRITICAL", Summary: "Reassigned to backup karigar",
	}); err != nil {
		t.Fatal(err)
	}
	entries, err := s.ReadSharedContext(ctx, demoTenant, []string{scope}, 5)
	if err != nil || len(entries) != 1 || entries[0].Version != 2 || entries[0].Severity != "CRITICAL" {
		t.Fatalf("expected version=2 CRITICAL shared context, got %+v (%v)", entries, err)
	}

	thread := "thread-" + scope
	msg := ledger.NewAgentMessage{
		TenantID: demoTenant, ThreadID: thread, FromAgent: "fabric", ToAgent: "purchase",
		Topic: "low_stock", Body: "Order 400m cambric", DedupeKey: "bus:" + thread,
	}
	if err := s.PostAgentMessage(ctx, msg); err != nil {
		t.Fatal(err)
	}
	// Duplicate post is a no-op.
	if err := s.PostAgentMessage(ctx, msg); err != nil {
		t.Fatal(err)
	}
	msgs, err := s.ListAgentMessages(ctx, demoTenant, thread, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("expected 1 deduplicated agent message, got %+v (%v)", msgs, err)
	}
	// agent_messages is strictly append-only.
	if _, err := s.Pool.Exec(ctx, `DELETE FROM agent_messages WHERE thread_id = $1`, thread); err == nil {
		t.Fatal("DELETE on agent_messages must be refused by the database")
	}

	poKey := "test-po:" + scope
	po1, err := s.CreatePurchaseOrder(ctx, ledger.NewPurchaseOrder{
		TenantID: demoTenant, SKU: "cambric-ivory", Meters: 300, CostPaise: 36_000_00,
		TriggeredBy: "manager", WorkflowID: "po:" + poKey, IdempotencyKey: poKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	po2, err := s.CreatePurchaseOrder(ctx, ledger.NewPurchaseOrder{
		TenantID: demoTenant, SKU: "cambric-ivory", Meters: 300, CostPaise: 36_000_00,
		TriggeredBy: "manager", WorkflowID: "po:" + poKey, IdempotencyKey: poKey,
	})
	if err != nil || po1.ID != po2.ID || po1.POCode != po2.POCode {
		t.Fatalf("CreatePurchaseOrder not idempotent: %+v vs %+v (%v)", po1, po2, err)
	}
}

func TestReleaseStock_RefusesReleaseAfterConsume(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	sku := fmt.Sprintf("consume-guard-%d", time.Now().UnixNano())
	if _, err := s.Pool.Exec(ctx, `INSERT INTO fabric_stock (tenant_id, sku, name, available_meters, reorder_point_meters)
		VALUES ($1, $2, 'Consume Guard Roll', 500.00, 100.00)`, demoTenant, sku); err != nil {
		t.Fatal(err)
	}
	o, err := s.CreateOrder(ctx, ledger.NewOrder{
		TenantID: demoTenant, BuyerName: "Consume Guard Buyer", ItemName: "kurtas",
		FabricSKU: sku, Quantity: 100, UnitPricePaise: 45000, DueDate: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	resKey := "reserve:" + o.ID
	res, err := s.ReserveStock(ctx, ledger.StockIntent{
		TenantID: demoTenant, OrderID: o.ID, OrderCode: o.Code, SKU: sku, Meters: 200, IdempotencyKey: resKey,
	})
	if err != nil || !res.Reserved {
		t.Fatalf("reserve failed: %+v %v", res, err)
	}
	if err := s.ConsumeStock(ctx, ledger.StockIntent{
		TenantID: demoTenant, OrderID: o.ID, OrderCode: o.Code, SKU: sku, Meters: 200, IdempotencyKey: "consume:" + o.ID,
	}); err != nil {
		t.Fatalf("consume failed: %v", err)
	}
	// Late Saga release AFTER fabric entered production must be refused (no phantom stock!).
	released, err := s.ReleaseStock(ctx, ledger.StockIntent{
		TenantID: demoTenant, OrderID: o.ID, OrderCode: o.Code, SKU: sku, Meters: 200, IdempotencyKey: "release:" + o.ID,
	}, resKey)
	if err != nil || released {
		t.Fatalf("ReleaseStock after ConsumeStock must be refused, got released=%v err=%v", released, err)
	}
	var avail, resv float64
	if err := s.Pool.QueryRow(ctx, `SELECT available_meters::float8, reserved_meters::float8 FROM fabric_stock WHERE tenant_id = $1 AND sku = $2`,
		demoTenant, sku).Scan(&avail, &resv); err != nil {
		t.Fatal(err)
	}
	if avail != 300 || resv != 0 {
		t.Fatalf("phantom stock created! want available=300 reserved=0, got %.2f/%.2f", avail, resv)
	}
}

func TestPayments_RejectedBillDoesNotBlockLegitimatePayout(t *testing.T) {
	s := openStore(t)
	o, lot := fixtureLot(t, s)
	ctx := context.Background()

	// Unsolicited fraudulent bill arrives BEFORE lot closes, and owner rejects it.
	fraudPay, out, err := s.ReservePayment(ctx, ledger.PaymentIntent{
		TenantID: demoTenant, OrderID: o.ID, LotID: lot.LotID, KarigarID: lot.KarigarID,
		Stage: "stitching", AmountPaise: 99_000_00, NeedsApproval: true, IdempotencyKey: "fraud:" + lot.LotID,
	})
	if err != nil || out != ledger.ReserveCreated {
		t.Fatalf("fraud reserve: %v %v", out, err)
	}
	if err := s.SetPaymentStatus(ctx, demoTenant, fraudPay.ID, ledger.PayRejected,
		ledger.Event{TenantID: demoTenant, OrderID: o.ID, Agent: "finance", Kind: "rejected", Message: "rejected fraud", DedupeKey: "rej:" + fraudPay.ID}); err != nil {
		t.Fatal(err)
	}

	// Legitimate payout on lot close must NOT be blocked by the rejected bill!
	realPay, out, err := s.ReservePayment(ctx, ledger.PaymentIntent{
		TenantID: demoTenant, OrderID: o.ID, LotID: lot.LotID, KarigarID: lot.KarigarID,
		Stage: "stitching", AmountPaise: 7_000_00, NeedsApproval: false, IdempotencyKey: "real:" + lot.LotID,
	})
	if err != nil || out != ledger.ReserveCreated || realPay.ID == fraudPay.ID {
		t.Fatalf("legitimate payout after REJECTED bill must succeed: out=%v id=%s err=%v", out, realPay.ID, err)
	}
}

func TestCreateOrder_IdempotencyKeyDeduplicates(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	key := fmt.Sprintf("order-idem-%d", time.Now().UnixNano())
	in := ledger.NewOrder{
		TenantID: demoTenant, BuyerName: "Idem Buyer", ItemName: "kurtas",
		Quantity: 50, UnitPricePaise: 45000, DueDate: time.Now().Add(time.Hour), IdempotencyKey: key,
	}
	o1, err := s.CreateOrder(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	o2, err := s.CreateOrder(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if o1.ID != o2.ID || o1.Code != o2.Code {
		t.Fatalf("CreateOrder not idempotent: %+v vs %+v", o1, o2)
	}
}

func TestInTenantTx_SetsTransactionLocalConfig(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	var inside string
	err := s.InTenantTx(ctx, demoTenant, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT current_setting('app.tenant_id', true)`).Scan(&inside)
	})
	if err != nil || inside != demoTenant {
		t.Fatalf("InTenantTx setting = %q (%v), want %q", inside, err, demoTenant)
	}
	var outside string
	_ = s.Pool.QueryRow(ctx, `SELECT COALESCE(current_setting('app.tenant_id', true), '')`).Scan(&outside)
	if outside != "" {
		t.Fatalf("app.tenant_id leaked outside transaction (unsafe for PgBouncer): %q", outside)
	}
}
