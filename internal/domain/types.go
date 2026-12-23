package domain

import (
	"fmt"
	"time"
)

// Order lifecycle.
const (
	OrderPendingApproval = "PENDING_APPROVAL"
	OrderInProgress      = "IN_PROGRESS"
	OrderQCPassed        = "QC_PASSED"
	OrderDispatched      = "DISPATCHED"
	OrderDelivered       = "DELIVERED"
	OrderRejected        = "REJECTED"
	OrderCancelled       = "CANCELLED"
)

// Lot lifecycle.
const (
	LotIssued      = "ISSUED"
	LotLate        = "LATE"
	LotCompleted   = "COMPLETED"
	LotShortClosed = "SHORT_CLOSED"
)

// Material movement directions (append-only ledger).
const (
	MoveIssue       = "ISSUE"
	MoveReturn      = "RETURN"
	MoveReject      = "REJECT"
	MoveTransferOut = "TRANSFER_OUT"
)

// Leak finding kinds — "it finds the money you can't see".
const (
	FindingShortReturn   = "SHORT_RETURN"
	FindingDuplicateBill = "DUPLICATE_BILL"
	FindingRejectedWork  = "REJECTED_WORK"
	FindingBillMismatch  = "BILL_MISMATCH"
)

// Agents in the fleet. Used for audit trails.
const (
	AgentOrder       = "order"
	AgentSales       = "sales"
	AgentPeople      = "people"
	AgentWork        = "work-order"
	AgentFabric      = "fabric"
	AgentPurchase    = "purchase"
	AgentFinance     = "finance"
	AgentDispatch    = "dispatch"
	AgentAccounts    = "accounts"
	AgentInbox       = "inbox"
	AgentTriage      = "triage"
	AgentSupervisor  = "manager"
	AgentOps         = "ops"
	AgentProcurement = "procurement"
	AgentComms       = "comms"
)

// Owner decisions on escalations.
const (
	DecisionApprove    = "approve"
	DecisionReject     = "reject"
	DecisionConfirm    = "confirm"
	DecisionExtend     = "extend"
	DecisionCloseShort = "close_short"
	DecisionShip       = "ship_partial"
	DecisionHold       = "hold"
	DecisionRestock    = "restock"
)

// OrderInput starts an Order Agent. Policy is snapshotted at start, so editing a
// factory's blueprint never changes the rules under an order already running.
type OrderInput struct {
	TenantID       string    `json:"tenant_id"`
	OrderID        string    `json:"order_id"`
	OrderCode      string    `json:"order_code"`
	BuyerName      string    `json:"buyer_name"`
	BuyerPhone     string    `json:"buyer_phone"`
	ItemName       string    `json:"item_name"`
	Quantity       int       `json:"quantity"`
	UnitPricePaise int64     `json:"unit_price_paise"`
	FabricSKU      string    `json:"fabric_sku"`
	DueDate        time.Time `json:"due_date"`
	Policy         Policy    `json:"policy"`
}

// LotAssignment is one work order handed to one karigar.
type LotAssignment struct {
	LotID        string    `json:"lot_id"`
	LotCode      string    `json:"lot_code"`
	Seq          int       `json:"seq"`
	KarigarID    string    `json:"karigar_id"`
	KarigarName  string    `json:"karigar_name"`
	KarigarPhone string    `json:"karigar_phone"`
	Units        float64   `json:"units"`
	PiecesIn     int       `json:"pieces_in"`
	SLADueAt     time.Time `json:"sla_due_at"`
	WorkflowID   string    `json:"workflow_id"`
}

// LotReturn is what comes back from a karigar — typed by a human, spoken in
// Hinglish, or read off a challan photo by the LLM layer.
type LotReturn struct {
	IdempotencyKey string  `json:"idempotency_key"`
	LotCode        string  `json:"lot_code"`
	ChallanNo      string  `json:"challan_no"`
	ReturnedUnits  float64 `json:"returned_units"`
	RejectedUnits  float64 `json:"rejected_units"`
	Source         string  `json:"source"`     // whatsapp_text | voice | photo | owner | api
	Confidence     float64 `json:"confidence"` // 0..1, lowest field confidence from extraction
	RawText        string  `json:"raw_text,omitempty"`
}

// OwnerDecision is the owner's one-tap answer to an escalation.
type OwnerDecision struct {
	EscalationID string     `json:"escalation_id"`
	Decision     string     `json:"decision"`
	Note         string     `json:"note,omitempty"`
	Correction   *LotReturn `json:"correction,omitempty"` // owner fixes a misread challan
}

// DeliveryConfirmation is proof that goods reached the buyer.
type DeliveryConfirmation struct {
	IdempotencyKey   string `json:"idempotency_key"`
	ReceivedBy       string `json:"received_by"`
	Proof            string `json:"proof"`
	Sender           string `json:"sender,omitempty"`
	UnverifiedSender bool   `json:"unverified_sender,omitempty"`
}

// SplitLotNotice notifies an active LotWorkflow that move_units were atomically
// carved off into a sibling lot so the parent reduces its issued target and
// spawns/tracks the child LotWorkflow inside the order's stage tree.
type SplitLotNotice struct {
	IdempotencyKey string        `json:"idempotency_key"`
	MoveUnits      float64       `json:"move_units"`
	NewIssued      float64       `json:"new_issued"`
	NewPiecesIn    int           `json:"new_pieces_in"`
	ChildLot       LotAssignment `json:"child_lot"`
	Reason         string        `json:"reason"`
}

// ReassignLotRequest is sent by the Company Manager / People Agent to move an
// open lot from a stalled or sick karigar to a healthy backup karigar live.
type ReassignLotRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	ToKarigarID    string `json:"to_karigar_id"`
	ToKarigarName  string `json:"to_karigar_name"`
	ToKarigarPhone string `json:"to_karigar_phone"`
	Reason         string `json:"reason"`
}

// TimelineEvent is one line of an agent's live, queryable story.
type TimelineEvent struct {
	At      time.Time `json:"at"`
	Agent   string    `json:"agent"`
	Message string    `json:"message"`
}

// Rupees formats paise as Indian rupees with lakh grouping: ₹1,40,000.
func Rupees(paise int64) string {
	neg := paise < 0
	if neg {
		paise = -paise
	}
	r, p := paise/100, paise%100
	s := fmt.Sprintf("%d", r)
	if len(s) > 3 {
		head, tail := s[:len(s)-3], s[len(s)-3:]
		out := ""
		for len(head) > 2 {
			out = "," + head[len(head)-2:] + out
			head = head[:len(head)-2]
		}
		s = head + out + "," + tail
	}
	if p != 0 {
		s = fmt.Sprintf("%s.%02d", s, p)
	}
	if neg {
		return "-₹" + s
	}
	return "₹" + s
}

// FormatUnits renders a quantity with its unit: "320 m", "100 pcs".
func FormatUnits(q float64, u Unit) string {
	if u == UnitMeters {
		if q == float64(int64(q)) {
			return fmt.Sprintf("%d m", int64(q))
		}
		return fmt.Sprintf("%.2f m", q)
	}
	return fmt.Sprintf("%d pcs", int64(q))
}
