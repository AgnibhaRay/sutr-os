package ledger

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// Dashboard is everything the owner console renders, in one round trip.
type Dashboard struct {
	Tenant         Tenant          `json:"tenant"`
	Stock          []StockItem     `json:"stock"`
	PurchaseOrders []PurchaseOrder `json:"purchase_orders"`
	SharedContext  []ContextEntry  `json:"shared_context"`
	AgentMessages  []AgentMessage  `json:"agent_messages"`
	Memories       []Memory        `json:"memories"`
	Orders         []OrderView     `json:"orders"`
	Escalations    []Escalation    `json:"escalations"`
	Events         []EventView     `json:"events"`
	Messages       []MessageView   `json:"messages"`
	Findings       []FindingView   `json:"findings"`
	Payments       []PaymentView   `json:"payments"`
	Stats          DashboardStats  `json:"stats"`
}

type DashboardStats struct {
	ActiveOrders     int   `json:"active_orders"`
	OpenLots         int   `json:"open_lots"`
	PaidPaise        int64 `json:"paid_paise"`
	LeaksFoundPaise  int64 `json:"leaks_found_paise"`
	AutonomousEvents int   `json:"autonomous_events"`
	HumanTaps        int   `json:"human_taps"`
}

type OrderView struct {
	Order
	Assessment json.RawMessage `json:"assessment"`
	Lots       []LotView       `json:"lots"`
}

type LotView struct {
	ID         string    `json:"id"`
	Code       string    `json:"lot_code"`
	Stage      string    `json:"stage"`
	Karigar    string    `json:"karigar"`
	Unit       string    `json:"unit"`
	PiecesIn   int       `json:"pieces_in"`
	PiecesOut  *int      `json:"pieces_out"`
	Issued     float64   `json:"issued"`
	Returned   float64   `json:"returned"`
	Rejected   float64   `json:"rejected"`
	Status     string    `json:"status"`
	ChaseCount int       `json:"chase_count"`
	SLADueAt   time.Time `json:"sla_due_at"`
	PaidPaise  int64     `json:"paid_paise"`
}

type EventView struct {
	ID        int64     `json:"id"`
	OrderCode string    `json:"order_code"`
	Agent     string    `json:"agent"`
	Kind      string    `json:"kind"`
	Message   string    `json:"message"`
	CreatedAt time.Time `json:"created_at"`
}

type MessageView struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Phone     string    `json:"phone"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
}

type FindingView struct {
	Kind        string    `json:"kind"`
	AmountPaise int64     `json:"amount_paise"`
	Detail      string    `json:"detail"`
	CreatedAt   time.Time `json:"created_at"`
}

type PaymentView struct {
	Karigar     string    `json:"karigar"`
	LotCode     string    `json:"lot_code"`
	Stage       string    `json:"stage"`
	AmountPaise int64     `json:"amount_paise"`
	Status      string    `json:"status"`
	BankRef     string    `json:"bank_ref"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Dashboard fans out all 9 independent read queries concurrently across the
// pgxpool via errgroup so one console refresh runs in ~1 RTT instead of 9.
func (s *Store) Dashboard(ctx context.Context, tenantID string) (Dashboard, error) {
	var d Dashboard
	var err error
	if d.Tenant, err = s.GetTenant(ctx, tenantID); err != nil {
		return d, err
	}

	g, gctx := errgroup.WithContext(ctx)
	var byOrder map[string][]LotView

	g.Go(func() error {
		var err error
		d.Stock, err = s.ListStock(gctx, tenantID)
		return err
	})

	g.Go(func() error {
		var err error
		d.Memories, err = s.RecallMemories(gctx, tenantID, "", "", 12)
		return err
	})

	g.Go(func() error {
		var err error
		d.SharedContext, err = s.ReadSharedContext(gctx, tenantID, nil, 20)
		return err
	})

	g.Go(func() error {
		var err error
		d.AgentMessages, err = s.ListAgentMessages(gctx, tenantID, "", 30)
		return err
	})

	g.Go(func() error {
		var err error
		d.PurchaseOrders, err = s.ListPurchaseOrders(gctx, tenantID, 15)
		return err
	})

	g.Go(func() error {
		rows, err := s.Pool.Query(gctx, `SELECT `+orderCols+`, COALESCE(assessment,'null'::jsonb)
			FROM orders WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT 20`, tenantID)
		if err != nil {
			return err
		}
		d.Orders, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (OrderView, error) {
			var o OrderView
			err := r.Scan(&o.ID, &o.TenantID, &o.Code, &o.BuyerName, &o.BuyerPhone, &o.ItemName, &o.Quantity,
				&o.UnitPricePaise, &o.FabricSKU, &o.DueDate, &o.Status, &o.CurrentStage, &o.WorkflowID, &o.CreatedAt, &o.Assessment)
			return o, err
		})
		if err != nil || len(d.Orders) == 0 {
			return err
		}
		// Scope lots query strictly to the 20 visible orders (eliminates full-history table scans).
		orderIDs := make([]string, len(d.Orders))
		for i, o := range d.Orders {
			orderIDs[i] = o.ID
		}
		lrows, err := s.Pool.Query(gctx, `
			SELECT l.order_id, l.id, l.lot_code, l.stage, k.name, l.unit, l.pieces_in, l.pieces_out,
			       b.issued::float8, b.returned::float8, b.rejected::float8, l.status, l.chase_count, l.sla_due_at,
			       COALESCE((SELECT amount_paise FROM payments p WHERE p.tenant_id = l.tenant_id AND p.lot_id = l.id AND p.status = 'PAID' LIMIT 1), 0)
			FROM lots l JOIN karigars k ON k.id = l.karigar_id JOIN lot_balances b ON b.lot_id = l.id
			WHERE l.tenant_id = $1 AND l.order_id = ANY($2::uuid[]) ORDER BY l.created_at, l.seq`, tenantID, orderIDs)
		if err != nil {
			return err
		}
		m := map[string][]LotView{}
		_, err = pgx.CollectRows(lrows, func(r pgx.CollectableRow) (struct{}, error) {
			var orderID string
			var l LotView
			err := r.Scan(&orderID, &l.ID, &l.Code, &l.Stage, &l.Karigar, &l.Unit, &l.PiecesIn, &l.PiecesOut,
				&l.Issued, &l.Returned, &l.Rejected, &l.Status, &l.ChaseCount, &l.SLADueAt, &l.PaidPaise)
			m[orderID] = append(m[orderID], l)
			return struct{}{}, err
		})
		byOrder = m
		return err
	})

	g.Go(func() error {
		var err error
		d.Escalations, err = s.ListEscalations(gctx, tenantID, true)
		return err
	})

	g.Go(func() error {
		rows, err := s.Pool.Query(gctx, `SELECT e.id, COALESCE(o.order_code,''), e.agent, e.kind, e.message, e.created_at
			FROM agent_events e LEFT JOIN orders o ON o.id = e.order_id
			WHERE e.tenant_id = $1 ORDER BY e.id DESC LIMIT 80`, tenantID)
		if err != nil {
			return err
		}
		d.Events, err = pgx.CollectRows(rows, pgx.RowToStructByPos[EventView])
		return err
	})

	g.Go(func() error {
		rows, err := s.Pool.Query(gctx, `SELECT id, recipient_name, recipient_phone, body, created_at
			FROM outbox_messages WHERE tenant_id = $1 ORDER BY id DESC LIMIT 40`, tenantID)
		if err != nil {
			return err
		}
		d.Messages, err = pgx.CollectRows(rows, pgx.RowToStructByPos[MessageView])
		return err
	})

	g.Go(func() error {
		rows, err := s.Pool.Query(gctx, `SELECT kind, amount_paise, detail, created_at
			FROM leak_findings WHERE tenant_id = $1 ORDER BY id DESC LIMIT 30`, tenantID)
		if err != nil {
			return err
		}
		d.Findings, err = pgx.CollectRows(rows, pgx.RowToStructByPos[FindingView])
		return err
	})

	g.Go(func() error {
		rows, err := s.Pool.Query(gctx, `SELECT k.name, l.lot_code, p.stage, p.amount_paise, p.status, COALESCE(p.bank_ref,''), p.updated_at
			FROM payments p JOIN karigars k ON k.id = p.karigar_id JOIN lots l ON l.id = p.lot_id
			WHERE p.tenant_id = $1 ORDER BY p.updated_at DESC LIMIT 30`, tenantID)
		if err != nil {
			return err
		}
		d.Payments, err = pgx.CollectRows(rows, pgx.RowToStructByPos[PaymentView])
		return err
	})

	g.Go(func() error {
		return s.Pool.QueryRow(gctx, `SELECT
			(SELECT COUNT(*) FROM orders WHERE tenant_id = $1 AND status NOT IN ('DELIVERED','REJECTED','CANCELLED')),
			(SELECT COUNT(*) FROM lots WHERE tenant_id = $1 AND status IN ('ISSUED','LATE')),
			COALESCE((SELECT SUM(amount_paise) FROM payments WHERE tenant_id = $1 AND status = 'PAID'), 0),
			COALESCE((SELECT SUM(amount_paise) FROM leak_findings WHERE tenant_id = $1), 0),
			(SELECT COUNT(*) FROM agent_events WHERE tenant_id = $1 AND kind <> 'escalated'),
			(SELECT COUNT(*) FROM escalations WHERE tenant_id = $1)`, tenantID).
			Scan(&d.Stats.ActiveOrders, &d.Stats.OpenLots, &d.Stats.PaidPaise, &d.Stats.LeaksFoundPaise,
				&d.Stats.AutonomousEvents, &d.Stats.HumanTaps)
	})

	if err := g.Wait(); err != nil {
		return d, err
	}
	for i := range d.Orders {
		d.Orders[i].Lots = byOrder[d.Orders[i].ID]
		if d.Orders[i].Lots == nil {
			d.Orders[i].Lots = []LotView{}
		}
	}
	return d, nil
}
