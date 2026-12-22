package activities

import (
	"context"
	"fmt"
	"strings"

	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// TriageInput asks the bounded Exception Triage Agent to investigate a late lot.
type TriageInput struct {
	LotContext
	Returned float64 `json:"returned"`
	Rejected float64 `json:"rejected"`
	Chases   int     `json:"chases"`
}

// RememberInput stores or reinforces a long-term episodic fact in Postgres.
type RememberInput struct {
	TenantID   string  `json:"tenant_id"`
	OrderID    string  `json:"order_id,omitempty"`
	EntityType string  `json:"entity_type"`
	EntityID   string  `json:"entity_id"`
	EntityName string  `json:"entity_name"`
	Fact       string  `json:"fact"`
	FactHash   string  `json:"fact_hash,omitempty"`
	Confidence float64 `json:"confidence"`
}

// SweepInput runs one proactive FactorySupervisor sweep.
type SweepInput struct {
	TenantID  string `json:"tenant_id"`
	Kind      string `json:"kind"` // standup | stock_audit | quality_audit | invoice_chase
	DedupeKey string `json:"dedupe_key"`
}

// TriageLateLot runs the bounded LLM Exception Triage Agent loop inside an activity
// so Temporal caches its proposal in history and never re-calls the LLM on replay.
func (a *Activities) TriageLateLot(ctx context.Context, in TriageInput) (agent.TriageProposal, error) {
	if a.Agents == nil {
		return agent.TriageProposal{
			Action: domain.DecisionExtend, ExtraDays: 2,
			Reason: "Default suggestion: extend 2 days or close short.", Confidence: 0.7, Source: "fallback",
		}, nil
	}
	tryHeartbeat(ctx, "triage_start")
	propagateTransient := tryAttempt(ctx) < 3
	prop, err := a.Agents.TriageLateLotWithRetry(ctx, agent.TriageRequest{
		TenantID:    in.TenantID,
		LotCode:     in.Lot.LotCode,
		Stage:       in.Stage.Name,
		Role:        in.Stage.Role,
		KarigarName: in.Lot.KarigarName,
		Unit:        in.Stage.Unit,
		Issued:      in.Lot.Units,
		Returned:    in.Returned,
		Rejected:    in.Rejected,
		Chases:      in.Chases,
	}, propagateTransient)
	if err != nil {
		return prop, err
	}
	_ = a.Store.RecordEvent(ctx, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentTriage, Kind: "triage_proposed",
		Message: fmt.Sprintf("Triage (%s, %d tools): recommends %q for lot %s — %s",
			prop.Source, len(prop.Trace), prop.Action, in.Lot.LotCode, prop.Reason),
		Data:      prop,
		DedupeKey: fmt.Sprintf("triage:%s:%d", in.Lot.LotID, in.Chases),
	})
	return prop, nil
}

// RememberFact writes or reinforces an episodic memory in Postgres.
func (a *Activities) RememberFact(ctx context.Context, in RememberInput) error {
	if err := a.Store.Remember(ctx, ledger.NewMemory{
		TenantID: in.TenantID, EntityType: in.EntityType, EntityID: in.EntityID,
		EntityName: in.EntityName, Fact: in.Fact, FactHash: in.FactHash, Confidence: in.Confidence,
	}); err != nil {
		return err
	}
	return a.Store.RecordEvent(ctx, ledger.Event{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentSupervisor, Kind: "memory_saved",
		Message:   fmt.Sprintf("Remembered [%s · %s]: %s", in.EntityType, in.EntityName, in.Fact),
		DedupeKey: "mem:" + in.EntityType + ":" + in.EntityID + ":" + in.FactHash,
	})
}

// RunSupervisorSweep executes one proactive factory-wide check (morning standup,
// stock watchdog, weekly quality audit, or overdue invoice chase).
func (a *Activities) RunSupervisorSweep(ctx context.Context, in SweepInput) (string, error) {
	t, err := a.Store.GetTenant(ctx, in.TenantID)
	if err != nil {
		return "", err
	}
	snap, err := a.Store.FactorySnapshot(ctx, in.TenantID)
	if err != nil {
		return "", err
	}

	switch in.Kind {
	case "standup":
		var parts []string
		parts = append(parts, fmt.Sprintf("%d active orders, %d open lots (%d late), %d items waiting for your tap",
			snap.ActiveOrders, snap.OpenLots, snap.LateLots, snap.OpenEscalations))
		if len(snap.LowStock) > 0 {
			parts = append(parts, fmt.Sprintf("%d fabric SKUs below reorder point", len(snap.LowStock)))
		}
		if len(snap.QualityAlerts) > 0 {
			parts = append(parts, fmt.Sprintf("%d karigars flagged on rework", len(snap.QualityAlerts)))
		}
		summary := fmt.Sprintf("Morning brief for %s: %s.", t.Name, strings.Join(parts, "; "))
		err := a.Note(ctx, NoteInput{
			TenantID: in.TenantID, Agent: domain.AgentSupervisor, Kind: "standup",
			Message: summary, DedupeKey: "sweep:" + in.DedupeKey,
			ToName: t.OwnerName, ToPhone: t.OwnerPhone, Body: summary,
		})
		return summary, err

	case "stock_audit":
		if len(snap.LowStock) == 0 {
			msg := "Stock watchdog: all fabric SKUs are above reorder point."
			_ = a.Note(ctx, NoteInput{TenantID: in.TenantID, Agent: domain.AgentFabric, Kind: "stock_audit",
				Message: msg, DedupeKey: "sweep:" + in.DedupeKey})
			return msg, nil
		}
		var names []string
		for _, s := range snap.LowStock {
			names = append(names, fmt.Sprintf("%s (%.0f m left, reorder at %.0f m)", s.SKU, s.Available, s.ReorderPoint))
			_ = a.Store.Remember(ctx, ledger.NewMemory{
				TenantID: in.TenantID, EntityType: "sku", EntityID: s.SKU, EntityName: s.Name,
				Fact:     fmt.Sprintf("Stock dipped below reorder point (%.0f m / %.0f m).", s.Available, s.ReorderPoint),
				FactHash: "low-stock:" + s.SKU, Confidence: 0.95,
			})
		}
		msg := "Stock watchdog alert — low fabric: " + strings.Join(names, ", ") + ". Ready to raise supplier PO."
		err := a.Note(ctx, NoteInput{
			TenantID: in.TenantID, Agent: domain.AgentFabric, Kind: "stock_audit",
			Message: msg, DedupeKey: "sweep:" + in.DedupeKey,
			ToName: t.OwnerName, ToPhone: t.OwnerPhone, Body: msg,
		})
		return msg, err

	case "quality_audit":
		if len(snap.QualityAlerts) == 0 {
			msg := "Quality review: all karigars are within acceptable rework thresholds."
			_ = a.Note(ctx, NoteInput{TenantID: in.TenantID, Agent: domain.AgentPeople, Kind: "quality_audit",
				Message: msg, DedupeKey: "sweep:" + in.DedupeKey})
			return msg, nil
		}
		var flagged []string
		for _, q := range snap.QualityAlerts {
			fact := fmt.Sprintf("High rework: %d of %d completed lots (%.0f%%) had defects.", q.ReworkCount, q.CompletedLots, q.ReworkPct)
			_ = a.Store.Remember(ctx, ledger.NewMemory{
				TenantID: in.TenantID, EntityType: "karigar", EntityID: q.Name, EntityName: q.Name,
				Fact: fact, FactHash: "quality-alert:" + q.KarigarID, Confidence: 0.96,
			})
			flagged = append(flagged, fmt.Sprintf("%s (%s, %.0f%% rework)", q.Name, q.Role, q.ReworkPct))
		}
		msg := "Weekly quality review flagged: " + strings.Join(flagged, ", ") + ". Deprioritized automatically by People agent."
		err := a.Note(ctx, NoteInput{
			TenantID: in.TenantID, Agent: domain.AgentPeople, Kind: "quality_audit",
			Message: msg, DedupeKey: "sweep:" + in.DedupeKey,
			ToName: t.OwnerName, ToPhone: t.OwnerPhone, Body: msg,
		})
		return msg, err

	case "invoice_chase":
		if len(snap.OverdueInvoices) == 0 {
			msg := "Invoice watchdog: no overdue buyer invoices."
			_ = a.Note(ctx, NoteInput{TenantID: in.TenantID, Agent: domain.AgentAccounts, Kind: "invoice_chase",
				Message: msg, DedupeKey: "sweep:" + in.DedupeKey})
			return msg, nil
		}
		for _, inv := range snap.OverdueInvoices {
			body := fmt.Sprintf("Namaste %s ji, invoice %s (%s for order %s) is overdue. Please share payment update.",
				inv.BuyerName, inv.InvoiceNo, domain.Rupees(inv.AmountPaise), inv.OrderCode)
			if a.Agents != nil {
				if d, err := a.Agents.DraftChaseMessage(ctx, agent.CommsRequest{
					TenantID: in.TenantID, EntityType: "buyer", RecipientName: inv.BuyerName, ChaseNo: 1,
					Context: fmt.Sprintf("invoice %s for %s (order %s) is overdue", inv.InvoiceNo, domain.Rupees(inv.AmountPaise), inv.OrderCode),
				}); err == nil && d.Body != "" {
					body = d.Body
				}
			}
			_ = a.Store.Remember(ctx, ledger.NewMemory{
				TenantID: in.TenantID, EntityType: "buyer", EntityID: inv.BuyerName, EntityName: inv.BuyerName,
				Fact:     fmt.Sprintf("Invoice %s (%s) went overdue past due date.", inv.InvoiceNo, domain.Rupees(inv.AmountPaise)),
				FactHash: "overdue:" + inv.InvoiceNo, Confidence: 0.95,
			})
			_ = a.Note(ctx, NoteInput{
				TenantID: in.TenantID, OrderID: inv.OrderID, Agent: domain.AgentAccounts, Kind: "invoice_chase",
				Message:   fmt.Sprintf("Chased %s for overdue invoice %s (%s).", inv.BuyerName, inv.InvoiceNo, domain.Rupees(inv.AmountPaise)),
				DedupeKey: "inv-chase:" + in.DedupeKey + ":" + inv.InvoiceNo,
				ToName:    inv.BuyerName, ToPhone: inv.BuyerPhone, Body: body,
			})
		}
		return fmt.Sprintf("Chased %d overdue invoices.", len(snap.OverdueInvoices)), nil
	}
	return "unknown sweep kind", nil
}
