package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

func (e *Engine) defaultSpecs() []Spec {
	return []Spec{
		e.quoteCapacitySpec(),
		e.leakAuditSpec(),
		e.productionPlanSpec(),
		e.stockWarehouseSpec(),
	}
}

// ------------------------------------------------ 1. Quote & Capacity Harness

type quoteHydrated struct {
	Qty          int
	UnitPaise    int64
	DaysAvail    int
	NeededMeters float64
	AvailMeters  float64
	Assessment   domain.Assessment
}

func (e *Engine) quoteCapacitySpec() Spec {
	return Spec{
		Name:         "quote_capacity",
		Intent:       IntentQuoteCheck,
		AllowedRoles: []string{"owner", "manager"},
		MaxSteps:     3,
		Timeout:      20 * time.Second,
		SystemPrompt: `You are Kedon's Quote & Capacity Harness for a garment factory owner.
Explain the grounded Assessment clearly in 2 short sentences using ONLY the exact rupee/day/meter numbers provided. Never recalculate or invent numbers. Return JSON: {"answer": "..."}`,
		Tools: func(tenantID string) []agent.Tool {
			return []agent.Tool{
				{
					Name:        "simulate_order_assessment",
					Description: "Deterministically calculate order cost, profit margin, and stage schedule using the factory's Policy.",
					Parameters: map[string]any{
						"type": "object",
						"properties": map[string]any{
							"quantity":          map[string]any{"type": "integer"},
							"unit_price_rupees": map[string]any{"type": "number"},
							"due_in_days":       map[string]any{"type": "integer"},
						},
					},
					Run: func(ctx context.Context, args json.RawMessage) (any, error) {
						var a struct {
							Quantity        int     `json:"quantity"`
							UnitPriceRupees float64 `json:"unit_price_rupees"`
							DueInDays       int     `json:"due_in_days"`
						}
						_ = json.Unmarshal(args, &a)
						if a.Quantity <= 0 {
							a.Quantity = 200
						}
						if a.UnitPriceRupees <= 0 {
							a.UnitPriceRupees = 450
						}
						if a.DueInDays <= 0 {
							a.DueInDays = 30
						}
						p := e.policyFor(ctx, tenantID)
						now := time.Now()
						return domain.AssessOrder(p, a.Quantity, int64(math.Round(a.UnitPriceRupees*100)), now, now.Add(p.Days(a.DueInDays))), nil
					},
				},
				{
					Name:        "get_fabric_stock",
					Description: "Read current available and reserved warehouse fabric meters.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return []ledger.StockItem{}, nil
						}
						return e.Store.ListStock(ctx, tenantID)
					},
				},
			}
		},
		ContextLoader: func(ctx context.Context, tenantID, prompt string) (string, any, error) {
			p := e.policyFor(ctx, tenantID)
			qty, unitPaise, days := parseQuoteParams(prompt, time.Now())
			now := time.Now()
			as := domain.AssessOrder(p, qty, unitPaise, now, now.Add(p.Days(days)))
			needed := math.Round(float64(qty)*p.FabricMetersPerPiece*100) / 100
			var avail float64
			if e.Store != nil {
				stock, err := e.Store.ListStock(ctx, tenantID)
				if err != nil {
					return "", nil, err
				}
				for _, s := range stock {
					avail += s.Available
				}
			}
			h := quoteHydrated{Qty: qty, UnitPaise: unitPaise, DaysAvail: days, NeededMeters: needed, AvailMeters: avail, Assessment: as}
			raw, _ := json.Marshal(h)
			return string(raw), h, nil
		},
		Verify: func(raw string, hydrated any) (VerifiedOutput, bool) {
			ans, ok := parseJSONAnswer(raw)
			if !ok {
				return VerifiedOutput{}, false
			}
			h := hydrated.(quoteHydrated)
			if !rupeesGrounded(ans, h.UnitPaise, h.Assessment.OrderValuePaise, h.Assessment.PlannedCostPaise, h.Assessment.MarginPaise, h.Assessment.FabricCostPaise) {
				return VerifiedOutput{}, false
			}
			return VerifiedOutput{Answer: ans, Highlights: quoteHighlights(h), Data: h, Verified: true}, true
		},
		Fallback: func(_ context.Context, _, _ string, hydrated any) (VerifiedOutput, error) {
			h := hydrated.(quoteHydrated)
			as := h.Assessment
			verdict := "Yes, you can take it"
			if !as.Feasible {
				verdict = fmt.Sprintf("Tight deadline — needs %d days but only %d available", as.DaysNeeded, as.DaysAvailable)
			} else if as.MarginPct < 10 {
				verdict = fmt.Sprintf("Low margin warning (%.1f%%)", as.MarginPct)
			}
			ans := fmt.Sprintf("%s: %d pcs @ %s (order value %s). You keep %s (%.1f%% margin); production + transit takes %d of %d days.",
				verdict, h.Qty, domain.Rupees(h.UnitPaise), domain.Rupees(as.OrderValuePaise),
				domain.Rupees(as.MarginPaise), as.MarginPct, as.DaysNeeded, as.DaysAvailable)
			if h.NeededMeters > h.AvailMeters {
				ans += fmt.Sprintf(" Fabric gap: needs %.0f m, warehouse has %.0f m — order %.0f m first.",
					h.NeededMeters, h.AvailMeters, h.NeededMeters-h.AvailMeters)
			}
			return VerifiedOutput{Answer: ans, Highlights: quoteHighlights(h), Data: h, Verified: true}, nil
		},
	}
}

func quoteHighlights(h quoteHydrated) []string {
	as := h.Assessment
	out := []string{
		fmt.Sprintf("You keep %s (%.1f%%)", domain.Rupees(as.MarginPaise), as.MarginPct),
		fmt.Sprintf("Timeline: %d / %d days", as.DaysNeeded, as.DaysAvailable),
		fmt.Sprintf("Fabric needed: %.0f m (in stock: %.0f m)", h.NeededMeters, h.AvailMeters),
	}
	if !as.AutoAccept && len(as.Reasons) > 0 {
		out = append(out, "Owner tap required: "+strings.Join(as.Reasons, "; "))
	}
	return out
}

// ----------------------------------------------- 2. Leak & Finance Audit Harness

type leakHydrated struct {
	TotalLeaksPaise int64
	Findings        []ledger.FindingView
	QualityAlerts   []ledger.QualityAlert
	OverdueInvoices []ledger.OverdueInvoice
	SharedContext   []ledger.ContextEntry
}

func (e *Engine) leakAuditSpec() Spec {
	return Spec{
		Name:         "leak_finance_audit",
		Intent:       IntentLeakAudit,
		AllowedRoles: []string{"owner"}, // Strict RBAC: only owner can audit finances & leaks
		MaxSteps:     3,
		Timeout:      20 * time.Second,
		SystemPrompt: `You are Kedon's Finance & Leak Audit Harness.
Summarize where the factory is losing money using ONLY the SQL-grounded leak_findings and rework alerts provided. Never invent amounts. Return JSON: {"answer": "..."}`,
		Tools: func(tenantID string) []agent.Tool {
			return []agent.Tool{
				{
					Name:        "get_leak_findings",
					Description: "Read verified duplicate-bill blocks, short fabric returns, and rejected-work findings from Postgres.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return []ledger.FindingView{}, nil
						}
						d, err := e.Store.Dashboard(ctx, tenantID)
						return d.Findings, err
					},
				},
				{
					Name:        "get_rework_alerts",
					Description: "Read karigars with rework rates >= 25% and overdue buyer invoices.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return ledger.FactorySnapshot{}, nil
						}
						return e.Store.FactorySnapshot(ctx, tenantID)
					},
				},
				{
					Name:        "read_shared_context",
					Description: "Read shared vendor risk and finance warnings published by sibling agents.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return []ledger.ContextEntry{}, nil
						}
						return e.Store.ReadSharedContext(ctx, tenantID, nil, 12)
					},
				},
			}
		},
		ContextLoader: func(ctx context.Context, tenantID, _ string) (string, any, error) {
			var h leakHydrated
			if e.Store != nil {
				d, err := e.Store.Dashboard(ctx, tenantID)
				if err != nil {
					return "", nil, err
				}
				h.Findings = d.Findings
				h.TotalLeaksPaise = d.Stats.LeaksFoundPaise
				h.SharedContext = d.SharedContext
				snap, err := e.Store.FactorySnapshot(ctx, tenantID)
				if err != nil {
					return "", nil, err
				}
				h.QualityAlerts = snap.QualityAlerts
				h.OverdueInvoices = snap.OverdueInvoices
			}
			raw, _ := json.Marshal(h)
			return string(raw), h, nil
		},
		Verify: func(raw string, hydrated any) (VerifiedOutput, bool) {
			ans, ok := parseJSONAnswer(raw)
			if !ok {
				return VerifiedOutput{}, false
			}
			h := hydrated.(leakHydrated)
			allowed := []int64{0, h.TotalLeaksPaise}
			for _, f := range h.Findings {
				allowed = append(allowed, f.AmountPaise)
			}
			for _, inv := range h.OverdueInvoices {
				allowed = append(allowed, inv.AmountPaise)
			}
			if !rupeesGrounded(ans, allowed...) {
				return VerifiedOutput{}, false
			}
			return VerifiedOutput{Answer: ans, Highlights: leakHighlights(h), Data: h, Verified: true}, true
		},
		Fallback: func(_ context.Context, _, _ string, hydrated any) (VerifiedOutput, error) {
			h := hydrated.(leakHydrated)
			var parts []string
			if h.TotalLeaksPaise > 0 {
				parts = append(parts, fmt.Sprintf("Kedon caught %s in direct leakage across %d ledger findings", domain.Rupees(h.TotalLeaksPaise), len(h.Findings)))
			} else {
				parts = append(parts, "Zero direct ledger leaks recorded yet on active orders")
			}
			for _, q := range h.QualityAlerts {
				parts = append(parts, fmt.Sprintf("%s (%s) has %.0f%% rework (%d/%d lots) — automatically deprioritized", q.Name, q.Role, q.ReworkPct, q.ReworkCount, q.CompletedLots))
			}
			if len(h.OverdueInvoices) > 0 {
				parts = append(parts, fmt.Sprintf("%d overdue buyer invoices pending collection", len(h.OverdueInvoices)))
			}
			return VerifiedOutput{Answer: strings.Join(parts, ". ") + ".", Highlights: leakHighlights(h), Data: h, Verified: true}, nil
		},
	}
}

func leakHighlights(h leakHydrated) []string {
	var out []string
	out = append(out, "Total caught: "+domain.Rupees(h.TotalLeaksPaise))
	for i, f := range h.Findings {
		if i >= 3 {
			break
		}
		out = append(out, fmt.Sprintf("%s · %s — %s", strings.ReplaceAll(f.Kind, "_", " "), domain.Rupees(f.AmountPaise), f.Detail))
	}
	for _, q := range h.QualityAlerts {
		out = append(out, fmt.Sprintf("Rework alert: %s (%.0f%%)", q.Name, q.ReworkPct))
	}
	return out
}

// ------------------------------------------------ 3. Production Plan Harness

type planHydrated struct {
	LotMatch      *ledger.LotRef
	Snapshot      ledger.FactorySnapshot
	Orders        []ledger.OrderView
	Escalations   []ledger.Escalation
	SharedContext []ledger.ContextEntry
	AgentMessages []ledger.AgentMessage
}

var reAskLot = regexp.MustCompile(`(?i)\b(M\d{4,})\b`)
var reRupeeMention = regexp.MustCompile(`₹\s*([\d,]+(?:\.\d{1,2})?)`)

// rupeesGrounded verifies every ₹ amount cited in an LLM answer matches a
// deterministic value from hydrated Postgres/domain data.
func rupeesGrounded(ans string, allowedPaise ...int64) bool {
	allowed := map[int64]bool{}
	for _, p := range allowedPaise {
		allowed[p] = true
	}
	for _, m := range reRupeeMention.FindAllStringSubmatch(ans, -1) {
		f, err := strconv.ParseFloat(strings.ReplaceAll(m[1], ",", ""), 64)
		if err != nil {
			return false
		}
		if !allowed[int64(math.Round(f*100))] {
			return false
		}
	}
	return true
}

func (e *Engine) productionPlanSpec() Spec {
	return Spec{
		Name:         "production_plan",
		Intent:       IntentProductionPlan,
		AllowedRoles: []string{"owner", "manager"},
		MaxSteps:     3,
		Timeout:      20 * time.Second,
		SystemPrompt: `You are Kedon's Factory Floor Planner Harness (English/Hinglish friendly).
Build a concise, prioritized action plan from the live orders, lots, and escalations provided. Return JSON: {"answer": "..."}`,
		Tools: func(tenantID string) []agent.Tool {
			return []agent.Tool{
				{
					Name:        "get_factory_snapshot",
					Description: "Read active orders, open/late lots, escalations, and low stock.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return ledger.FactorySnapshot{}, nil
						}
						return e.Store.FactorySnapshot(ctx, tenantID)
					},
				},
				{
					Name:        "recall_memories",
					Description: "Recall episodic memories about karigars, buyers, or the factory.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return []ledger.Memory{}, nil
						}
						return e.Store.RecallMemories(ctx, tenantID, "", "", 6)
					},
				},
				{
					Name:        "read_shared_context",
					Description: "Read the factory Shared Context Blackboard published by all specialist agents.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return []ledger.ContextEntry{}, nil
						}
						return e.Store.ReadSharedContext(ctx, tenantID, nil, 15)
					},
				},
				{
					Name:        "read_agent_messages",
					Description: "Read recent inter-agent handoffs and coordination threads.",
					Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
						if e.Store == nil {
							return []ledger.AgentMessage{}, nil
						}
						return e.Store.ListAgentMessages(ctx, tenantID, "", 15)
					},
				},
			}
		},
		ContextLoader: func(ctx context.Context, tenantID, prompt string) (string, any, error) {
			var h planHydrated
			if e.Store != nil {
				if m := reAskLot.FindStringSubmatch(prompt); m != nil {
					if ref, err := e.Store.FindLot(ctx, tenantID, m[1]); err == nil {
						h.LotMatch = &ref
					}
				}
				var err error
				if h.Snapshot, err = e.Store.FactorySnapshot(ctx, tenantID); err != nil {
					return "", nil, err
				}
				d, err := e.Store.Dashboard(ctx, tenantID)
				if err != nil {
					return "", nil, err
				}
				h.Orders = d.Orders
				h.Escalations = d.Escalations
				h.SharedContext = d.SharedContext
				h.AgentMessages = d.AgentMessages
			}
			raw, _ := json.Marshal(h)
			return string(raw), h, nil
		},
		Verify: func(raw string, hydrated any) (VerifiedOutput, bool) {
			ans, ok := parseJSONAnswer(raw)
			if !ok {
				return VerifiedOutput{}, false
			}
			h := hydrated.(planHydrated)
			return VerifiedOutput{Answer: ans, Highlights: planHighlights(h), Data: h, Verified: true}, true
		},
		Fallback: func(_ context.Context, _, _ string, hydrated any) (VerifiedOutput, error) {
			h := hydrated.(planHydrated)
			if h.LotMatch != nil {
				l := h.LotMatch
				ans := fmt.Sprintf("Lot %s is currently with %s in stage %s (status: %s).", l.LotCode, l.KarigarName, l.Stage, l.Status)
				return VerifiedOutput{Answer: ans, Highlights: planHighlights(h), Data: h, Verified: true}, nil
			}
			s := h.Snapshot
			ans := fmt.Sprintf("Floor plan: %d active orders, %d open lots (%d late), and %d items waiting for your tap.",
				s.ActiveOrders, s.OpenLots, s.LateLots, s.OpenEscalations)
			if s.OpenEscalations > 0 {
				ans += " First priority: clear the open items in 'Needs you'."
			} else if s.OpenLots > 0 {
				ans += " Everything is on track — agents are tracking karigar SLAs automatically."
			} else {
				ans += " Floor is clear and ready for new buyer orders."
			}
			return VerifiedOutput{Answer: ans, Highlights: planHighlights(h), Data: h, Verified: true}, nil
		},
	}
}

func planHighlights(h planHydrated) []string {
	var out []string
	for _, esc := range h.Escalations {
		out = append(out, fmt.Sprintf("Needs tap (%s): %s", esc.Agent, esc.Question))
	}
	for _, o := range h.Orders {
		if o.Status == domain.OrderDelivered || o.Status == domain.OrderRejected || o.Status == domain.OrderCancelled {
			continue
		}
		out = append(out, fmt.Sprintf("%s · %s (%d %s) — %s", o.Code, o.BuyerName, o.Quantity, o.ItemName, o.CurrentStage))
	}
	return out
}

// ------------------------------------------------ 4. Stock Warehouse Harness

func (e *Engine) stockWarehouseSpec() Spec {
	return Spec{
		Name:         "stock_warehouse",
		Intent:       IntentStockCheck,
		AllowedRoles: []string{"owner", "manager", "karigar"},
		MaxSteps:     2,
		Timeout:      15 * time.Second,
		SystemPrompt: `You are Kedon's Warehouse Stock Harness. Report exact available and reserved meters per SKU from the context. Return JSON: {"answer": "..."}`,
		Tools: func(tenantID string) []agent.Tool {
			return []agent.Tool{{
				Name:        "get_fabric_stock",
				Description: "Read live warehouse fabric SKU meters (available vs reserved).",
				Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
					if e.Store == nil {
						return []ledger.StockItem{}, nil
					}
					return e.Store.ListStock(ctx, tenantID)
				},
			}}
		},
		ContextLoader: func(ctx context.Context, tenantID, _ string) (string, any, error) {
			var items []ledger.StockItem
			if e.Store != nil {
				var err error
				if items, err = e.Store.ListStock(ctx, tenantID); err != nil {
					return "", nil, err
				}
			}
			raw, _ := json.Marshal(items)
			return string(raw), items, nil
		},
		Verify: func(raw string, hydrated any) (VerifiedOutput, bool) {
			ans, ok := parseJSONAnswer(raw)
			if !ok {
				return VerifiedOutput{}, false
			}
			items := hydrated.([]ledger.StockItem)
			return VerifiedOutput{Answer: ans, Highlights: stockHighlights(items), Data: items, Verified: true}, true
		},
		Fallback: func(_ context.Context, _, _ string, hydrated any) (VerifiedOutput, error) {
			items := hydrated.([]ledger.StockItem)
			if len(items) == 0 {
				return VerifiedOutput{Answer: "No fabric SKUs found in warehouse.", Verified: true}, nil
			}
			var parts []string
			var total float64
			for _, it := range items {
				total += it.Available
				s := fmt.Sprintf("%s: %.0f m available (%.0f m reserved)", it.Name, it.Available, it.Reserved)
				if it.LowStock {
					s += " [LOW]"
				}
				parts = append(parts, s)
			}
			ans := fmt.Sprintf("Warehouse holds %.0f m total available fabric — %s.", total, strings.Join(parts, "; "))
			return VerifiedOutput{Answer: ans, Highlights: stockHighlights(items), Data: items, Verified: true}, nil
		},
	}
}

func stockHighlights(items []ledger.StockItem) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		tag := "OK"
		if it.LowStock {
			tag = "REORDER"
		}
		out = append(out, fmt.Sprintf("%s (%s): %.0f m avail / %.0f m reserved [%s]", it.Name, it.SKU, it.Available, it.Reserved, tag))
	}
	return out
}

func (e *Engine) policyFor(ctx context.Context, tenantID string) domain.Policy {
	if e.Store != nil {
		if t, err := e.Store.GetTenant(ctx, tenantID); err == nil {
			return t.Policy
		}
	}
	return domain.DefaultPolicy()
}

var (
	reQty   = regexp.MustCompile(`(?i)\b([\d,]+)\s*(?:kurt[aie]s?|shirts?|pcs|pieces|units)\b`)
	rePrice = regexp.MustCompile(`(?i)(?:₹|rs\.?|at\s*₹?|@\s*₹?)\s*([\d,]+(?:\.\d{1,2})?)`)
	reDays  = regexp.MustCompile(`(?i)\b(?:in|within)\s+(\d+)\s*days?\b`)
	reByDay = regexp.MustCompile(`(?i)\bby\s+(\d{1,2})\s+(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\b`)
)

func parseQuoteParams(prompt string, now time.Time) (qty int, unitPaise int64, days int) {
	qty, unitPaise, days = 500, 45000, 35
	if m := reQty.FindStringSubmatch(prompt); m != nil {
		if n, err := strconv.Atoi(strings.ReplaceAll(m[1], ",", "")); err == nil && n > 0 {
			qty = n
		}
	}
	if m := rePrice.FindStringSubmatch(prompt); m != nil {
		if f, err := strconv.ParseFloat(strings.ReplaceAll(m[1], ",", ""), 64); err == nil && f > 0 {
			unitPaise = int64(math.Round(f * 100))
		}
	}
	if m := reDays.FindStringSubmatch(prompt); m != nil {
		if d, err := strconv.Atoi(m[1]); err == nil && d > 0 {
			days = d
		}
	} else if m := reByDay.FindStringSubmatch(prompt); m != nil {
		dayNum, _ := strconv.Atoi(m[1])
		mon, err := time.Parse("Jan", strings.ToUpper(m[2][:1])+strings.ToLower(m[2][1:3]))
		if err == nil && dayNum >= 1 && dayNum <= 31 {
			target := time.Date(now.Year(), mon.Month(), dayNum, 18, 0, 0, 0, now.Location())
			if target.Before(now) {
				target = target.AddDate(1, 0, 0)
			}
			if d := int(math.Ceil(target.Sub(now).Hours() / 24)); d > 0 {
				days = d
			}
		}
	}
	return
}
