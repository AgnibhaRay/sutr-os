export interface StageSpec {
  name: string;
  role: string;
  unit: string;
  units_per_piece: number;
  rate_paise: number;
  sla_days: number;
  tolerance_pct: number;
  max_lots: number;
}

export interface AutonomyConfig {
  daily_token_budget?: number;
  daily_auto_spend_limit_paise?: number;
  max_turns_per_mission?: number;
  max_delegation_depth?: number;
  max_auto_rework_pct?: number;
  max_auto_po_paise?: number;
}

export interface Tenant {
  id: string;
  name: string;
  owner_name: string;
  owner_phone: string;
  policy: {
    stages: StageSpec[];
    day_seconds: number;
    autonomy?: AutonomyConfig;
  };
}

export interface StockItem {
  sku: string;
  name: string;
  available_meters: number;
  reserved_meters: number;
  reorder_point_meters: number;
  low_stock: boolean;
  updated_at: string;
}

export interface PurchaseOrder {
  id: string;
  po_code?: string;
  sku: string;
  meters: number;
  supplier_name?: string;
  cost_paise: number;
  estimated_cost_paise?: number;
  status: string;
  created_at?: string;
}

export interface ContextEntry {
  id: string;
  scope: string;
  key: string;
  author_agent: string;
  severity: "INFO" | "WARN" | "CRITICAL" | string;
  summary: string;
  version: number;
  taint_level?: string;
  updated_at: string;
}

export interface AgentMessage {
  id: number;
  thread_id: string;
  from_agent: string;
  to_agent: string;
  topic: string;
  body: string;
  created_at: string;
}

export interface MemoryItem {
  id: string;
  entity_type: string;
  entity_id: string;
  entity_name: string;
  fact: string;
  confidence: number;
  observations: number;
  last_observed_at?: string;
}

export interface LotView {
  id: string;
  lot_code: string;
  stage: string;
  karigar: string;
  unit: string;
  pieces_in: number;
  pieces_out?: number | null;
  issued: number;
  returned: number;
  rejected: number;
  status: string;
  chase_count: number;
  sla_due_at: string;
  paid_paise: number;
}

export interface OrderView {
  id: string;
  order_code: string;
  buyer_name: string;
  buyer_phone: string;
  item_name: string;
  quantity: number;
  unit_price_paise: number;
  fabric_sku: string;
  due_date: string;
  status: string;
  current_stage: string;
  workflow_id: string;
  created_at: string;
  lots: LotView[];
}

export interface Escalation {
  id: string;
  workflow_id: string;
  order_id?: string;
  agent: string;
  kind: string;
  question: string;
  options: string[];
  status: string;
  decision?: string;
  note?: string;
  created_at: string;
}

export interface EventView {
  id: number;
  order_code: string;
  agent: string;
  kind: string;
  message: string;
  created_at: string;
}

export interface MessageView {
  id: number;
  name: string;
  phone: string;
  body: string;
  created_at: string;
}

export interface FindingView {
  kind: string;
  amount_paise: number;
  detail: string;
  created_at: string;
}

export interface PaymentView {
  karigar: string;
  lot_code: string;
  stage: string;
  amount_paise: number;
  status: string;
  bank_ref: string;
  updated_at: string;
}

export interface DashboardStats {
  active_orders: number;
  open_lots: number;
  paid_paise: number;
  leaks_found_paise: number;
  autonomous_events: number;
  human_taps: number;
}

export interface Dashboard {
  tenant: Tenant;
  stock: StockItem[];
  purchase_orders: PurchaseOrder[];
  shared_context: ContextEntry[];
  agent_messages: AgentMessage[];
  memories: MemoryItem[];
  orders: OrderView[];
  escalations: Escalation[];
  events: EventView[];
  messages: MessageView[];
  findings: FindingView[];
  payments: PaymentView[];
  stats: DashboardStats;
}

export interface AgentSession {
  workflow_id: string;
  tenant_id: string;
  agent_name: string;
  goal: string;
  sender_role: string;
  thread_id: string;
  parent_workflow_id: string;
  delegation_depth: number;
  taint_level: string;
  status: string;
  turns: number;
  total_tokens: number;
  writes_executed: number;
  hitl_approvals: number;
  final_summary: string;
  created_at: string;
  updated_at: string;
}

export interface ToolExecution {
  id: string;
  workflow_id: string;
  agent_name: string;
  turn_no: number;
  tool_call_id: string;
  tool_name: string;
  risk_tier: string;
  idempotency_key: string;
  args_json?: unknown;
  policy_verdict: string;
  status: string;
  result_json?: unknown;
  created_at: string;
}

export interface DailyUsage {
  tokens_used: number;
  llm_calls: number;
  auto_writes: number;
  auto_spend_paise: number;
}

export interface LiveOrchestrationSnapshot {
  dashboard: Dashboard;
  sessions: AgentSession[];
  tool_executions: ToolExecution[];
  usage: DailyUsage;
  autonomy_policy: AutonomyConfig;
  server_time: string;
}

export interface AgentEvent {
  seq: number;
  type: string;
  turn_no: number;
  timestamp: string;
  agent_name: string;
  role?: string;
  title: string;
  content?: string;
  tool_name?: string;
  risk_tier?: string;
  policy_verdict?: string;
  status?: string;
  tokens?: number;
  taint_level?: string;
}

export interface SessionBundle {
  session: AgentSession;
  events: AgentEvent[];
  children: AgentSession[];
  escalations: Escalation[];
  usage: DailyUsage;
}

export interface ToolPolicyView {
  name: string;
  default_tier: string;
  effective_tier: string;
  mutating: boolean;
  sensitive_sink: boolean;
  description: string;
}

export interface AgentSpecView {
  name: string;
  title: string;
  default_max_turns: number;
  can_delegate_to: string[];
  tools: ToolPolicyView[];
}

export interface AgentSpecsResponse {
  tenant_name: string;
  autonomy: AutonomyConfig;
  usage: DailyUsage;
  specs: AgentSpecView[];
}

export type FleetNodeId =
  | "owner"
  | "manager"
  | "comms"
  | "order"
  | "ops"
  | "procurement"
  | "finance";

export interface StoryItem {
  id: string;
  ts: string;
  kind: "handoff" | "tool" | "guard" | "warn";
  from: FleetNodeId;
  to: FleetNodeId;
  route: string;
  badge: string;
  tone: "cobalt" | "ok" | "warn" | "bad" | "violet";
  title: string;
  desc: string;
}
