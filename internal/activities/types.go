// Package activities holds every side effect the agent fleet can perform.
// Workflows decide; activities do. Each activity is idempotent — safe to retry
// after a crash — because every write is keyed by a deterministic dedupe key.
package activities

import (
	"time"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
)

type AssessInput struct {
	Order domain.OrderInput `json:"order"`
	Now   time.Time         `json:"now"`
}

type StatusInput struct {
	TenantID  string `json:"tenant_id"`
	OrderID   string `json:"order_id"`
	Status    string `json:"status"`
	Stage     string `json:"stage"`
	Agent     string `json:"agent"`
	Message   string `json:"message"`
	DedupeKey string `json:"dedupe_key"`
}

type EscalateInput struct {
	TenantID   string   `json:"tenant_id"`
	OrderID    string   `json:"order_id"`
	WorkflowID string   `json:"workflow_id"`
	Agent      string   `json:"agent"`
	Kind       string   `json:"kind"`
	Question   string   `json:"question"`
	Options    []string `json:"options"`
	Context    any      `json:"context,omitempty"`
	DedupeKey  string   `json:"dedupe_key"`
}

type CancelEscalationInput struct {
	TenantID     string `json:"tenant_id"`
	EscalationID string `json:"escalation_id"`
	Reason       string `json:"reason"`
}

type NoteInput struct {
	TenantID  string `json:"tenant_id"`
	OrderID   string `json:"order_id"`
	Agent     string `json:"agent"`
	Kind      string `json:"kind"`
	Message   string `json:"message"`
	DedupeKey string `json:"dedupe_key"`
	// Optional outbound message.
	ToName  string `json:"to_name,omitempty"`
	ToPhone string `json:"to_phone,omitempty"`
	Body    string `json:"body,omitempty"`
}

type PlanStageInput struct {
	TenantID  string           `json:"tenant_id"`
	OrderID   string           `json:"order_id"`
	OrderCode string           `json:"order_code"`
	Stage     domain.StageSpec `json:"stage"`
	PiecesIn  int              `json:"pieces_in"`
	SLADueAt  time.Time        `json:"sla_due_at"`
}

type LotContext struct {
	TenantID  string               `json:"tenant_id"`
	OrderID   string               `json:"order_id"`
	OrderCode string               `json:"order_code"`
	ItemName  string               `json:"item_name"`
	Stage     domain.StageSpec     `json:"stage"`
	Lot       domain.LotAssignment `json:"lot"`
	Policy    domain.Policy        `json:"policy"`
}

type ChaseInput struct {
	LotContext
	ChaseNo int `json:"chase_no"`
}

type RecordReturnInput struct {
	LotContext
	Return domain.LotReturn `json:"return"`
}

type Balance struct {
	Issued   float64 `json:"issued"`
	Returned float64 `json:"returned"`
	Rejected float64 `json:"rejected"`
	New      bool    `json:"new"` // false = this challan was already recorded
}

type CloseLotInput struct {
	LotContext
	Recon              domain.Reconciliation `json:"recon"`
	PiecesOut          int                   `json:"pieces_out"`
	Status             string                `json:"status"`
	ShortValuePaise    int64                 `json:"short_value_paise"`
	RejectedValuePaise int64                 `json:"rejected_value_paise"`
}

// PaymentRequest asks the Finance agent to pay for a lot.
type PaymentRequest struct {
	TenantID       string `json:"tenant_id"`
	OrderID        string `json:"order_id"`
	LotID          string `json:"lot_id"`
	LotCode        string `json:"lot_code"`
	KarigarID      string `json:"karigar_id"`
	KarigarName    string `json:"karigar_name"`
	KarigarPhone   string `json:"karigar_phone"`
	Stage          string `json:"stage"`
	ChallanNo      string `json:"challan_no"`
	AmountPaise    int64  `json:"amount_paise"`
	IdempotencyKey string `json:"idempotency_key"`
	NeedsApproval  bool   `json:"needs_approval"`
	Source         string `json:"source"` // lot_close | vendor_bill
}

type ReserveResult struct {
	PaymentID       string                `json:"payment_id"`
	Outcome         ledger.ReserveOutcome `json:"outcome"`
	Status          string                `json:"status"`
	ExistingAmount  int64                 `json:"existing_amount"`
	ExistingChallan string                `json:"existing_challan"`
	BankRef         string                `json:"bank_ref"`
}

type PaymentStatusInput struct {
	TenantID  string `json:"tenant_id"`
	OrderID   string `json:"order_id"`
	PaymentID string `json:"payment_id"`
	Status    string `json:"status"`
	Message   string `json:"message"`
}

type TransferInput struct {
	TenantID       string `json:"tenant_id"`
	PaymentID      string `json:"payment_id"`
	IdempotencyKey string `json:"idempotency_key"`
	Beneficiary    string `json:"beneficiary"`
	AmountPaise    int64  `json:"amount_paise"`
	Narration      string `json:"narration"`
}

type MarkPaidInput struct {
	Request   PaymentRequest `json:"request"`
	PaymentID string         `json:"payment_id"`
	BankRef   string         `json:"bank_ref"`
	Replayed  bool           `json:"replayed"`
}

type FindingInput struct {
	TenantID    string `json:"tenant_id"`
	OrderID     string `json:"order_id"`
	LotID       string `json:"lot_id"`
	Agent       string `json:"agent"`
	Kind        string `json:"kind"`
	AmountPaise int64  `json:"amount_paise"`
	Detail      string `json:"detail"`
	DedupeKey   string `json:"dedupe_key"`
}

type ShipInput struct {
	TenantID   string `json:"tenant_id"`
	OrderID    string `json:"order_id"`
	OrderCode  string `json:"order_code"`
	ItemName   string `json:"item_name"`
	BuyerName  string `json:"buyer_name"`
	BuyerPhone string `json:"buyer_phone"`
	Pieces     int    `json:"pieces"`
}

type ConfirmDeliveryInput struct {
	ShipInput
	UnitPricePaise int64  `json:"unit_price_paise"`
	ReceivedBy     string `json:"received_by"`
	Proof          string `json:"proof"`
}

type CloseOrderInput struct {
	TenantID        string `json:"tenant_id"`
	OrderID         string `json:"order_id"`
	OrderCode       string `json:"order_code"`
	FabricCostPaise int64  `json:"fabric_cost_paise"`
}

type ExtractInput struct {
	TenantID   string `json:"tenant_id"`
	ExternalID string `json:"external_id"`
	Sender     string `json:"sender"`
	Text       string `json:"text"`
}

// Route actions decided by the inbox resolver.
const (
	RouteLotReturn  = "lot_return"
	RouteVendorBill = "vendor_bill"
	RouteDelivery   = "delivery"
	RouteAgentComms = "agent_comms"
	RouteNote       = "note"
	RouteUnroutable = "unroutable"
)

// Route is where an inbound message goes.
type Route struct {
	Action     string                       `json:"action"`
	WorkflowID string                       `json:"workflow_id,omitempty"`
	OrderID    string                       `json:"order_id,omitempty"`
	Return     *domain.LotReturn            `json:"return,omitempty"`
	Payment    *PaymentRequest              `json:"payment,omitempty"`
	Delivery   *domain.DeliveryConfirmation `json:"delivery,omitempty"`
	Policy     *domain.Policy               `json:"policy,omitempty"`
	Reason     string                       `json:"reason"`
}

type ResolveInput struct {
	ExtractInput
	Extraction llm.Extraction `json:"extraction"`
}

type StockInput struct {
	TenantID       string  `json:"tenant_id"`
	OrderID        string  `json:"order_id"`
	OrderCode      string  `json:"order_code"`
	SKU            string  `json:"sku"`
	Meters         float64 `json:"meters"`
	IdempotencyKey string  `json:"idempotency_key"`
	ReserveKey     string  `json:"reserve_key,omitempty"`
}
