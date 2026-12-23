package tools

import (
	"context"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

// WorkflowLauncher decouples tool execution from Temporal's workflow package
// (avoiding import cycles and making every tool unit-testable with a mock).
type WorkflowLauncher interface {
	StartOrderWorkflow(ctx context.Context, in domain.OrderInput) error
	StartPurchaseWorkflow(ctx context.Context, req PurchaseLaunchRequest) error
	StartLotWorkflow(ctx context.Context, req SplitLotLaunchRequest) error
	SignalSplitLot(ctx context.Context, parentWorkflowID string, notice domain.SplitLotNotice) error
	SignalReassignLot(ctx context.Context, workflowID string, req domain.ReassignLotRequest) error
	StartPaymentWorkflow(ctx context.Context, req PaymentLaunchRequest) error
	SignalCancelOrder(ctx context.Context, workflowID, reason string) error
}

// PurchaseLaunchRequest launches a deterministic PurchaseWorkflow from a tool.
type PurchaseLaunchRequest struct {
	TenantID       string        `json:"tenant_id"`
	SKU            string        `json:"sku"`
	SupplierName   string        `json:"supplier_name"`
	Meters         float64       `json:"meters"`
	TriggeredBy    string        `json:"triggered_by"`
	ThreadID       string        `json:"thread_id"`
	IdempotencyKey string        `json:"idempotency_key"`
	PreApproved    bool          `json:"pre_approved,omitempty"`
	Policy         domain.Policy `json:"policy"`
}

// SplitLotLaunchRequest starts a LotWorkflow for a newly carved split lot.
type SplitLotLaunchRequest struct {
	TenantID string               `json:"tenant_id"`
	Order    ledger.Order         `json:"order"`
	Stage    domain.StageSpec     `json:"stage"`
	Lot      domain.LotAssignment `json:"lot"`
	Policy   domain.Policy        `json:"policy"`
}

// PaymentLaunchRequest routes an agent-proposed payout through PaymentWorkflow.
type PaymentLaunchRequest struct {
	TenantID       string        `json:"tenant_id"`
	OrderID        string        `json:"order_id"`
	LotID          string        `json:"lot_id"`
	LotCode        string        `json:"lot_code"`
	KarigarID      string        `json:"karigar_id"`
	KarigarName    string        `json:"karigar_name"`
	KarigarPhone   string        `json:"karigar_phone"`
	Stage          string        `json:"stage"`
	AmountPaise    int64         `json:"amount_paise"`
	IdempotencyKey string        `json:"idempotency_key"`
	Source         string        `json:"source"`
	Policy         domain.Policy `json:"policy"`
}

// ToolDef combines governance metadata with the OpenAI-compatible schema.
type ToolDef struct {
	Meta        policy.ToolMeta `json:"meta"`
	Description string          `json:"description"`
	Parameters  map[string]any  `json:"parameters"`
}

var (
	allAgents  = []string{domain.AgentSupervisor, domain.AgentOps, domain.AgentProcurement, domain.AgentComms, domain.AgentFinance}
	staffRoles = []string{"owner", "manager", "system"}
	allRoles   = []string{"owner", "manager", "karigar", "system"}
)

// Catalog returns every governed tool definition in the Kedon agent runtime.
func Catalog() map[string]ToolDef {
	return map[string]ToolDef{
		// ==================== TIER 0: READ-ONLY TOOLS ====================
		"get_factory_snapshot": {
			Meta: policy.ToolMeta{
				Name: "get_factory_snapshot", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
			},
			Description: "Get live factory counts: active orders, open/late lots, low-stock fabric SKUs, and karigar quality alerts.",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{}},
		},
		"list_open_lots": {
			Meta: policy.ToolMeta{
				Name: "list_open_lots", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
			},
			Description: "List active (ISSUED/LATE) production lots with remaining units, assigned karigar, SLA, and exact CAS version.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"limit": map[string]any{"type": "integer"}},
			},
		},
		"get_lot": {
			Meta: policy.ToolMeta{
				Name: "get_lot", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
				RequiredFields: []string{"lot_code"},
			},
			Description: "Fetch live details, issued/returned/rejected balance, remaining units, and exact CAS version for one lot (e.g. M0052).",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"lot_code": map[string]any{"type": "string"}},
				"required":   []string{"lot_code"},
			},
		},
		"list_karigars": {
			Meta: policy.ToolMeta{
				Name: "list_karigars", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
				RequiredFields: []string{"role"},
			},
			Description: "List karigars for a role (dyer, tailor, embroiderer, finisher) with capacity, rework_pct, and active_lots.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"role": map[string]any{"type": "string", "enum": []string{"dyer", "tailor", "embroiderer", "finisher"}}},
				"required":   []string{"role"},
			},
		},
		"get_fabric_stock": {
			Meta: policy.ToolMeta{
				Name: "get_fabric_stock", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
			},
			Description: "List warehouse fabric SKUs with available_meters, reserved_meters, and reorder_point_meters.",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{}},
		},
		"list_purchase_orders": {
			Meta: policy.ToolMeta{
				Name: "list_purchase_orders", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: staffRoles,
			},
			Description: "List recent fabric purchase orders (ORDERED, NEEDS_APPROVAL, RECEIVED) to avoid duplicate replenishment.",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{}},
		},
		"read_shared_context": {
			Meta: policy.ToolMeta{
				Name: "read_shared_context", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
			},
			Description: "Read live facts published by sibling agents on the Shared Context Blackboard (includes version for CAS updates).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"scopes": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
			},
		},
		"read_agent_messages": {
			Meta: policy.ToolMeta{
				Name: "read_agent_messages", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: staffRoles,
			},
			Description: "Read recent inter-agent handoffs and communications on the message bus.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"thread_id": map[string]any{"type": "string"}},
			},
		},
		"recall_memories": {
			Meta: policy.ToolMeta{
				Name: "recall_memories", DefaultTier: policy.Tier0Read,
				AllowedAgents: allAgents, AllowedRoles: allRoles,
			},
			Description: "Recall long-term episodic memories about a karigar, buyer, sku, or factory. Omit entity_type and entity_id to list all recent memories in one call (do not guess arbitrary entity_id strings).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entity_type": map[string]any{"type": "string"},
					"entity_id":   map[string]any{"type": "string"},
				},
			},
		},
		"simulate_order_assessment": {
			Meta: policy.ToolMeta{
				Name: "simulate_order_assessment", DefaultTier: policy.Tier0Read,
				AllowedAgents:  []string{domain.AgentSupervisor},
				AllowedRoles:   staffRoles,
				RequiredFields: []string{"quantity", "unit_price_rupees", "due_in_days"},
				NumericBounds: map[string]policy.NumericBound{
					"quantity":          {Min: 1, Max: 100_000},
					"unit_price_rupees": {Min: 1, Max: 1_000_000},
					"due_in_days":       {Min: 1, Max: 365},
				},
			},
			Description: "Run deterministic pricing, margin, and schedule feasibility math (domain.AssessOrder) before creating an order.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"quantity":          map[string]any{"type": "integer"},
					"unit_price_rupees": map[string]any{"type": "number"},
					"due_in_days":       map[string]any{"type": "integer"},
				},
				"required": []string{"quantity", "unit_price_rupees", "due_in_days"},
			},
		},

		// ==================== TIER 1: IN-POLICY AUTO-WRITES ====================
		"reassign_lot_cas": {
			Meta: policy.ToolMeta{
				Name: "reassign_lot_cas", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  []string{domain.AgentOps},
				AllowedRoles:   staffRoles,
				Mutating:       true,
				RequiredFields: []string{"lot_code", "to_karigar", "expected_version", "reason"},
				NumericBounds:  map[string]policy.NumericBound{"expected_version": {Min: 1, Max: 1_000_000}},
			},
			Description: "Atomically reassign an open lot to a backup karigar of the matching role using CAS expected_version from get_lot.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"lot_code":         map[string]any{"type": "string"},
					"to_karigar":       map[string]any{"type": "string", "description": "Karigar name (e.g. 'Salma') or UUID from list_karigars"},
					"expected_version": map[string]any{"type": "integer"},
					"reason":           map[string]any{"type": "string"},
				},
				"required": []string{"lot_code", "to_karigar", "expected_version", "reason"},
			},
		},
		"split_lot_cas": {
			Meta: policy.ToolMeta{
				Name: "split_lot_cas", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  []string{domain.AgentOps},
				AllowedRoles:   staffRoles,
				Mutating:       true,
				RequiredFields: []string{"lot_code", "move_units", "to_karigar", "expected_version", "reason"},
				NumericBounds: map[string]policy.NumericBound{
					"move_units":       {Min: 1, Max: 100_000},
					"expected_version": {Min: 1, Max: 1_000_000},
				},
			},
			Description: "Carve move_units off an open lot into a new sibling lot for a healthy backup karigar (e.g. broken machine), using CAS expected_version.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"lot_code":         map[string]any{"type": "string"},
					"move_units":       map[string]any{"type": "number"},
					"to_karigar":       map[string]any{"type": "string", "description": "Karigar name (e.g. 'Salma') or UUID from list_karigars"},
					"expected_version": map[string]any{"type": "integer"},
					"reason":           map[string]any{"type": "string"},
				},
				"required": []string{"lot_code", "move_units", "to_karigar", "expected_version", "reason"},
			},
		},
		"raise_purchase_order": {
			Meta: policy.ToolMeta{
				Name: "raise_purchase_order", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  []string{domain.AgentProcurement},
				AllowedRoles:   staffRoles,
				Mutating:       true,
				SensitiveSink:  true, // blocked from untrusted WhatsApp taint
				RequiredFields: []string{"sku", "meters", "reason"},
				NumericBounds:  map[string]policy.NumericBound{"meters": {Min: 10, Max: 100_000}},
			},
			Description: "Launch a durable PurchaseWorkflow for fabric replenishment (auto-executes up to factory PO ceiling; pauses for owner HITL if larger). supplier_name is optional and defaults to approved mill 'Surat Textile Mills'.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"sku":           map[string]any{"type": "string"},
					"meters":        map[string]any{"type": "number"},
					"supplier_name": map[string]any{"type": "string"},
					"reason":        map[string]any{"type": "string"},
				},
				"required": []string{"sku", "meters", "reason"},
			},
		},
		"create_and_start_order": {
			Meta: policy.ToolMeta{
				Name: "create_and_start_order", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  []string{domain.AgentSupervisor},
				AllowedRoles:   staffRoles,
				Mutating:       true,
				SensitiveSink:  true,
				RequiredFields: []string{"buyer_name", "item_name", "quantity", "unit_price_rupees", "due_in_days"},
				NumericBounds: map[string]policy.NumericBound{
					"quantity":          {Min: 1, Max: 100_000},
					"unit_price_rupees": {Min: 1, Max: 1_000_000},
					"due_in_days":       {Min: 1, Max: 365},
				},
			},
			Description: "Create a buyer order in Postgres and start OrderWorkflow (auto-executes if within margin/size policy; else pauses for owner HITL).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"buyer_name":        map[string]any{"type": "string"},
					"buyer_phone":       map[string]any{"type": "string"},
					"item_name":         map[string]any{"type": "string"},
					"fabric_sku":        map[string]any{"type": "string"},
					"quantity":          map[string]any{"type": "integer"},
					"unit_price_rupees": map[string]any{"type": "number"},
					"due_in_days":       map[string]any{"type": "integer"},
				},
				"required": []string{"buyer_name", "item_name", "quantity", "unit_price_rupees", "due_in_days"},
			},
		},
		"send_whatsapp_message": {
			Meta: policy.ToolMeta{
				Name: "send_whatsapp_message", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  []string{domain.AgentOps, domain.AgentProcurement, domain.AgentComms, domain.AgentFinance},
				AllowedRoles:   staffRoles,
				Mutating:       true,
				RequiredFields: []string{"recipient_name", "body"},
			},
			Description: "Send a short Hinglish WhatsApp message to a verified karigar, buyer, or owner registered in this factory.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"recipient_name": map[string]any{"type": "string"},
					"body":           map[string]any{"type": "string"},
					"order_code":     map[string]any{"type": "string"},
				},
				"required": []string{"recipient_name", "body"},
			},
		},
		"publish_shared_context_cas": {
			Meta: policy.ToolMeta{
				Name: "publish_shared_context_cas", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  allAgents,
				AllowedRoles:   staffRoles,
				Mutating:       true,
				RequiredFields: []string{"scope", "key", "severity", "summary"},
			},
			Description: "Publish a structured fact onto the Shared Context Blackboard (pass expected_version for CAS or -1 for upsert).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"scope":            map[string]any{"type": "string"},
					"key":              map[string]any{"type": "string"},
					"severity":         map[string]any{"type": "string", "enum": []string{"INFO", "WARN", "CRITICAL"}},
					"summary":          map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
				},
				"required": []string{"scope", "key", "severity", "summary"},
			},
		},
		"post_agent_message": {
			Meta: policy.ToolMeta{
				Name: "post_agent_message", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  allAgents,
				AllowedRoles:   staffRoles,
				Mutating:       true,
				RequiredFields: []string{"to_agent", "topic", "body"},
			},
			Description: "Log an informational audit memo on the inter-agent bus. NOTE: memo-only — this does NOT wake up or execute the target agent and NEVER mutates lots/POs/WhatsApp. To make a specialist agent actually execute work, call delegate_to_agent.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"to_agent": map[string]any{"type": "string"},
					"topic":    map[string]any{"type": "string"},
					"body":     map[string]any{"type": "string"},
				},
				"required": []string{"to_agent", "topic", "body"},
			},
		},
		"remember_fact": {
			Meta: policy.ToolMeta{
				Name: "remember_fact", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  allAgents,
				AllowedRoles:   staffRoles,
				Mutating:       true,
				RequiredFields: []string{"entity_type", "entity_id", "fact"},
			},
			Description: "Store a durable episodic memory about a karigar, buyer, sku, or factory for future missions.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entity_type": map[string]any{"type": "string", "enum": []string{"karigar", "buyer", "sku", "factory"}},
					"entity_id":   map[string]any{"type": "string"},
					"fact":        map[string]any{"type": "string"},
				},
				"required": []string{"entity_type", "entity_id", "fact"},
			},
		},

		// ==================== TIER 2: HIGH-BLAST-RADIUS HITL WRITES ====================
		"propose_vendor_payout": {
			Meta: policy.ToolMeta{
				Name: "propose_vendor_payout", DefaultTier: policy.Tier1AutoWrite, // promoted to Tier 2 if > AutoPayLimit
				AllowedAgents:  []string{domain.AgentFinance},
				AllowedRoles:   staffRoles,
				Mutating:       true,
				SensitiveSink:  true, // strictly blocked under CaMeL untrusted taint
				RequiredFields: []string{"lot_code", "amount_rupees", "reason"},
				NumericBounds:  map[string]policy.NumericBound{"amount_rupees": {Min: 1, Max: 5_000_000}},
			},
			Description: "Submit a vendor payout through deterministic PaymentWorkflow (enforces Postgres uniqueness lock & bank idempotency).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"lot_code":      map[string]any{"type": "string"},
					"amount_rupees": map[string]any{"type": "number"},
					"reason":        map[string]any{"type": "string"},
				},
				"required": []string{"lot_code", "amount_rupees", "reason"},
			},
		},
		"cancel_order": {
			Meta: policy.ToolMeta{
				Name: "cancel_order", DefaultTier: policy.Tier2HITL,
				AllowedAgents:  []string{domain.AgentSupervisor},
				AllowedRoles:   []string{"owner", "manager"},
				Mutating:       true,
				SensitiveSink:  true,
				RequiredFields: []string{"order_code", "reason"},
			},
			Description: "Cancel an active order and trigger fabric stock Saga release (ALWAYS requires owner HITL approval).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"order_code": map[string]any{"type": "string"},
					"reason":     map[string]any{"type": "string"},
				},
				"required": []string{"order_code", "reason"},
			},
		},

		// ==================== ORCHESTRATION & HITL PRIMITIVES ====================
		"delegate_to_agent": {
			Meta: policy.ToolMeta{
				Name: "delegate_to_agent", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  []string{domain.AgentSupervisor, domain.AgentOps, domain.AgentProcurement, domain.AgentComms},
				AllowedRoles:   staffRoles,
				RequiredFields: []string{"target_agent", "objective", "boundaries"},
			},
			Description: "Delegate a scoped sub-goal to a specialist autonomous agent (ops, procurement, comms, finance) with explicit boundaries and output format.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"target_agent":    map[string]any{"type": "string", "enum": []string{"ops", "procurement", "comms", "finance"}},
					"objective":       map[string]any{"type": "string"},
					"boundaries":      map[string]any{"type": "string"},
					"expected_output": map[string]any{"type": "string"},
				},
				"required": []string{"target_agent", "objective", "boundaries"},
			},
		},
		"escalate_to_owner": {
			Meta: policy.ToolMeta{
				Name: "escalate_to_owner", DefaultTier: policy.Tier1AutoWrite,
				AllowedAgents:  allAgents,
				AllowedRoles:   staffRoles,
				RequiredFields: []string{"question"},
			},
			Description: "Pause durably at zero CPU and ask the factory owner for a decision when blocked or outside policy.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"question": map[string]any{"type": "string"},
					"options":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
				"required": []string{"question"},
			},
		},
	}
}

// ToolDefinitionsForAgent returns the static OpenAI tool schema slice for one persona.
func ToolDefinitionsForAgent(agentName string) []map[string]any {
	spec, ok := GetSpec(agentName)
	if !ok {
		return nil
	}
	cat := Catalog()
	defs := make([]map[string]any, 0, len(spec.AllowedTools))
	for _, name := range spec.AllowedTools {
		td, ok := cat[name]
		if !ok {
			continue
		}
		defs = append(defs, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        td.Meta.Name,
				"description": td.Description,
				"parameters":  td.Parameters,
			},
		})
	}
	return defs
}
