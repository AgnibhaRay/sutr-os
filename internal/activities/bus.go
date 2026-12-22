package activities

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
)

// PublishContextInput writes or updates a fact on the factory Shared Context Blackboard.
type PublishContextInput struct {
	TenantID    string `json:"tenant_id"`
	Scope       string `json:"scope"`
	Key         string `json:"key"`
	AuthorAgent string `json:"author_agent"`
	Severity    string `json:"severity"` // INFO | WARN | CRITICAL
	Summary     string `json:"summary"`
	Data        any    `json:"data,omitempty"`
}

// AgentMessageInput records an immutable inter-agent message on the bus.
type AgentMessageInput struct {
	TenantID  string `json:"tenant_id"`
	ThreadID  string `json:"thread_id"`
	FromAgent string `json:"from_agent"`
	ToAgent   string `json:"to_agent"`
	Topic     string `json:"topic"`
	Body      string `json:"body"`
	Payload   any    `json:"payload,omitempty"`
	DedupeKey string `json:"dedupe_key"`
}

// CreatePOInput creates or resumes a supplier Purchase Order idempotently.
type CreatePOInput struct {
	TenantID       string  `json:"tenant_id"`
	SKU            string  `json:"sku"`
	SupplierName   string  `json:"supplier_name"`
	Meters         float64 `json:"meters"`
	CostPaise      int64   `json:"cost_paise"`
	NeedsApproval  bool    `json:"needs_approval"`
	TriggeredBy    string  `json:"triggered_by"`
	WorkflowID     string  `json:"workflow_id"`
	IdempotencyKey string  `json:"idempotency_key"`
}

// UpdatePOStatusInput transitions a Purchase Order's status and writes an audit event.
type UpdatePOStatusInput struct {
	TenantID     string  `json:"tenant_id"`
	POID         string  `json:"po_id"`
	POCode       string  `json:"po_code"`
	Status       string  `json:"status"` // ORDERED | CANCELLED | RECEIVED
	Message      string  `json:"message"`
	DedupeKey    string  `json:"dedupe_key"`
	SupplierName string  `json:"supplier_name,omitempty"`
	SKU          string  `json:"sku,omitempty"`
	Meters       float64 `json:"meters,omitempty"`
	CostPaise    int64   `json:"cost_paise,omitempty"`
}

// ReassignLotInput transfers an active lot to a replacement karigar.
type ReassignLotInput struct {
	TenantID        string `json:"tenant_id"`
	LotID           string `json:"lot_id"`
	NewKarigarID    string `json:"new_karigar_id"`
	NewKarigarName  string `json:"new_karigar_name"`
	NewKarigarPhone string `json:"new_karigar_phone"`
	Reason          string `json:"reason"`
	IdempotencyKey  string `json:"idempotency_key"`
}

// PublishContext writes a structured fact onto the shared context blackboard.
func (a *Activities) PublishContext(ctx context.Context, in PublishContextInput) error {
	return a.Store.PublishContext(ctx, ledger.UpsertContextInput{
		TenantID:    in.TenantID,
		Scope:       in.Scope,
		Key:         in.Key,
		AuthorAgent: in.AuthorAgent,
		Severity:    in.Severity,
		Summary:     in.Summary,
		Data:        in.Data,
	})
}

// PostAgentMessage appends an idempotent inter-agent handoff or notification.
func (a *Activities) PostAgentMessage(ctx context.Context, in AgentMessageInput) error {
	return a.Store.PostAgentMessage(ctx, ledger.NewAgentMessage{
		TenantID:  in.TenantID,
		ThreadID:  in.ThreadID,
		FromAgent: in.FromAgent,
		ToAgent:   in.ToAgent,
		Topic:     in.Topic,
		Body:      in.Body,
		Payload:   in.Payload,
		DedupeKey: in.DedupeKey,
	})
}

// CreatePurchaseOrder records a fabric PO idempotently, logs an audit event,
// and dispatches a supplier WhatsApp when auto-ordered.
func (a *Activities) CreatePurchaseOrder(ctx context.Context, in CreatePOInput) (ledger.PurchaseOrder, error) {
	po, err := a.Store.CreatePurchaseOrder(ctx, ledger.NewPurchaseOrder{
		TenantID:       in.TenantID,
		SKU:            in.SKU,
		SupplierName:   in.SupplierName,
		Meters:         in.Meters,
		CostPaise:      in.CostPaise,
		NeedsApproval:  in.NeedsApproval,
		TriggeredBy:    in.TriggeredBy,
		WorkflowID:     in.WorkflowID,
		IdempotencyKey: in.IdempotencyKey,
	})
	if err != nil {
		return po, err
	}

	msg := fmt.Sprintf("PO %s created for %.0f m of %s from %s (%s, triggered by %s).",
		po.POCode, po.Meters, po.SKU, po.SupplierName, domain.Rupees(po.CostPaise), po.TriggeredBy)
	if in.NeedsApproval {
		msg += " Awaiting owner approval."
	}
	if err := a.Store.RecordEvent(ctx, ledger.Event{
		TenantID:  in.TenantID,
		Agent:     domain.AgentPurchase,
		Kind:      "po_created",
		Message:   msg,
		Data:      po,
		DedupeKey: "po-created:" + po.ID,
	}); err != nil {
		return po, err
	}

	if !in.NeedsApproval {
		if err := a.Store.SendMessage(ctx, ledger.Message{
			TenantID: in.TenantID,
			Name:     po.SupplierName,
			Phone:    "+91-98000-00999",
			Body: fmt.Sprintf("Namaste %s, Purchase Order %s: please dispatch %.0f m of %s (%s). Reply when dispatched.",
				po.SupplierName, po.POCode, po.Meters, po.SKU, domain.Rupees(po.CostPaise)),
			DedupeKey: "po-msg:" + po.ID,
		}); err != nil {
			return po, err
		}
	}
	return po, nil
}

// UpdatePOStatus transitions a PO status (ORDERED / CANCELLED / RECEIVED) and
// notifies the supplier on approval.
func (a *Activities) UpdatePOStatus(ctx context.Context, in UpdatePOStatusInput) error {
	dedupe := in.DedupeKey
	if dedupe == "" {
		dedupe = "po-status:" + in.POID + ":" + strings.ToLower(in.Status)
	}
	if err := a.Store.UpdatePOStatus(ctx, in.TenantID, in.POID, in.Status, ledger.Event{
		TenantID:  in.TenantID,
		Agent:     domain.AgentPurchase,
		Kind:      "po_" + strings.ToLower(in.Status),
		Message:   in.Message,
		DedupeKey: dedupe,
	}); err != nil {
		return err
	}
	if in.Status == "ORDERED" && in.SupplierName != "" {
		return a.Store.SendMessage(ctx, ledger.Message{
			TenantID: in.TenantID,
			Name:     in.SupplierName,
			Phone:    "+91-98000-00999",
			Body: fmt.Sprintf("Namaste %s, Purchase Order %s approved: please dispatch %.0f m of %s (%s). Reply when dispatched.",
				in.SupplierName, in.POCode, in.Meters, in.SKU, domain.Rupees(in.CostPaise)),
			DedupeKey: "po-msg:" + in.POID,
		})
	}
	return nil
}

// ReassignLotKarigar moves an open lot to a replacement karigar in Postgres.
func (a *Activities) ReassignLotKarigar(ctx context.Context, in ReassignLotInput) error {
	err := a.Store.ReassignLot(ctx, in.TenantID, in.LotID, in.NewKarigarID, in.NewKarigarName, in.NewKarigarPhone, in.Reason, in.IdempotencyKey)
	if errors.Is(err, ledger.ErrNotFound) {
		return nonRetryable(err, "NotFound")
	}
	return err
}

// GetTenantPolicy fetches a factory's autonomy blueprint for supervisor-spawned workflows.
func (a *Activities) GetTenantPolicy(ctx context.Context, tenantID string) (domain.Policy, error) {
	t, err := a.Store.GetTenant(ctx, tenantID)
	if errors.Is(err, ledger.ErrNotFound) {
		return domain.Policy{}, nonRetryable(err, "TenantNotFound")
	}
	if err != nil {
		return domain.Policy{}, err
	}
	return t.Policy, nil
}
