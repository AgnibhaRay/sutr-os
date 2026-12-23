import type {
  FleetNodeId,
  LiveOrchestrationSnapshot,
  StoryItem,
  ToolExecution,
} from "./types";

export const DEFAULT_TENANT = "11111111-1111-1111-1111-111111111111";

export interface FleetNodeMeta {
  id: FleetNodeId;
  label: string;
  tag: string;
  role: string;
  hub?: boolean;
  aliases: string[];
  position: { x: number; y: number };
}

export const FLEET_NODES: FleetNodeMeta[] = [
  {
    id: "owner",
    label: "Factory Owner",
    tag: "HITL TAP",
    role: "Approves Tier-2 policy exceptions only",
    aliases: ["owner", "human"],
    position: { x: 40, y: 36 },
  },
  {
    id: "manager",
    label: "Company Manager",
    tag: "HUB AGENT",
    role: "Orchestrates fleet & delegates missions",
    hub: true,
    aliases: ["manager", "supervisor", "all"],
    position: { x: 350, y: 24 },
  },
  {
    id: "comms",
    label: "Inbox & Comms",
    tag: "HINGLISH",
    role: "WhatsApp intake, negotiation & taint guard",
    aliases: ["comms", "inbox", "triage"],
    position: { x: 680, y: 36 },
  },
  {
    id: "order",
    label: "Order & Dispatch",
    tag: "PIPELINE",
    role: "Pricing, stage fan-out, QC & invoicing",
    aliases: ["order", "sales", "dispatch"],
    position: { x: 20, y: 266 },
  },
  {
    id: "ops",
    label: "Production Ops",
    tag: "FLOOR CAS",
    role: "Karigar ranking, lot splits & SLA chases",
    aliases: ["ops", "people", "work-order"],
    position: { x: 256, y: 292 },
  },
  {
    id: "procurement",
    label: "Fabric & Purchase",
    tag: "STOCK LOCK",
    role: "Row-locked warehouse stock & supplier POs",
    aliases: ["procurement", "fabric", "purchase"],
    position: { x: 492, y: 292 },
  },
  {
    id: "finance",
    label: "Finance & Ledger",
    tag: "ZERO DUP",
    role: "Idempotent UTR payouts, leaks & P&L close",
    aliases: ["finance", "accounts"],
    position: { x: 728, y: 266 },
  },
];

const ALIAS_MAP = new Map<string, FleetNodeId>();
export const NODE_META_MAP = new Map<FleetNodeId, FleetNodeMeta>();
for (const n of FLEET_NODES) {
  NODE_META_MAP.set(n.id, n);
  ALIAS_MAP.set(n.id, n.id);
  for (const a of n.aliases) ALIAS_MAP.set(a, n.id);
}

export function mapAgentToNode(name?: string | null): FleetNodeId {
  if (!name) return "manager";
  return ALIAS_MAP.get(name.toLowerCase()) ?? "manager";
}

export function formatRupees(paise?: number | null): string {
  const n = Number(paise ?? 0) / 100;
  return "₹" + n.toLocaleString("en-IN", { maximumFractionDigits: 0 });
}

export function shortTime(ts?: string | null): string {
  if (!ts) return "";
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function targetForTool(tool: string, agent: FleetNodeId): FleetNodeId {
  if (tool.includes("whatsapp")) return "comms";
  if (tool.includes("stock") || tool.includes("purchase")) return "procurement";
  if (tool.includes("payout")) return "finance";
  if (tool.includes("lot")) return "ops";
  if (tool.includes("order")) return "order";
  if (tool.includes("escalate")) return "owner";
  return agent;
}

function nextStageAgent(agent: string, kind: string): FleetNodeId {
  if (kind === "escalated") return "owner";
  if (kind === "paid" || kind === "duplicate_bill" || kind === "leak_found") return "finance";
  const m = mapAgentToNode(agent);
  if (m === "comms") return "manager";
  if (m === "order") return "ops";
  if (m === "ops") return kind === "lot_closed" ? "finance" : "ops";
  if (m === "procurement") return "ops";
  return "manager";
}

function summarizeTool(ex: ToolExecution): string {
  try {
    const raw =
      typeof ex.args_json === "string"
        ? JSON.parse(ex.args_json)
        : ex.args_json ?? {};
    if (raw && typeof raw === "object") {
      const entries = Object.entries(raw as Record<string, unknown>)
        .slice(0, 3)
        .map(([k, v]) => `${k}=${typeof v === "object" ? JSON.stringify(v) : String(v)}`);
      if (entries.length) return entries.join(" · ");
    }
  } catch {
    // ignore invalid json
  }
  return ex.idempotency_key ? `Key: ${ex.idempotency_key}` : `Status: ${ex.status}`;
}

export function buildStoryline(snap: LiveOrchestrationSnapshot | null): StoryItem[] {
  if (!snap) return [];
  const items: StoryItem[] = [];
  const dash = snap.dashboard;
  const sessByWF = new Map(snap.sessions.map((s) => [s.workflow_id, s]));

  for (const s of snap.sessions) {
    if (s.parent_workflow_id && sessByWF.has(s.parent_workflow_id)) {
      const p = sessByWF.get(s.parent_workflow_id)!;
      items.push({
        id: "del:" + s.workflow_id,
        ts: s.created_at,
        kind: "handoff",
        from: mapAgentToNode(p.agent_name),
        to: mapAgentToNode(s.agent_name),
        route: `${p.agent_name} → ${s.agent_name}`,
        badge: s.status,
        tone: s.status === "COMPLETED" ? "ok" : s.status === "RUNNING" ? "cobalt" : "warn",
        title: `Delegated mission to ${s.agent_name}`,
        desc: s.final_summary || s.goal,
      });
    } else {
      items.push({
        id: "sess:" + s.workflow_id,
        ts: s.updated_at || s.created_at,
        kind: s.status === "BLOCKED" ? "guard" : "handoff",
        from: s.sender_role === "owner" ? "owner" : "comms",
        to: mapAgentToNode(s.agent_name),
        route: `${s.sender_role || "system"} → ${s.agent_name}`,
        badge: `${s.status} · ${s.turns}t`,
        tone: s.status === "COMPLETED" ? "ok" : s.status === "BLOCKED" ? "bad" : "cobalt",
        title: s.goal || `${s.agent_name} mission`,
        desc:
          s.final_summary ||
          `Active session (${s.writes_executed} writes · ${s.total_tokens.toLocaleString()} tokens)`,
      });
    }
  }

  for (const m of dash.agent_messages || []) {
    items.push({
      id: "msg:" + m.id,
      ts: m.created_at,
      kind: "handoff",
      from: mapAgentToNode(m.from_agent),
      to: m.to_agent === "all" ? "ops" : mapAgentToNode(m.to_agent),
      route: `${m.from_agent} → ${m.to_agent}`,
      badge: m.topic || "handoff",
      tone: "violet",
      title: `Inter-agent handoff · ${m.topic}`,
      desc: m.body,
    });
  }

  for (const ex of snap.tool_executions || []) {
    const denied =
      ex.policy_verdict === "DENY_REPLAN" ||
      ex.policy_verdict === "BLOCK_FATAL" ||
      ex.status === "DENIED" ||
      ex.status === "BLOCKED";
    const hitl =
      ex.policy_verdict === "REQUIRE_APPROVAL" || ex.status === "WAITING_HITL";
    const from = mapAgentToNode(ex.agent_name);
    items.push({
      id: "tool:" + ex.id,
      ts: ex.created_at,
      kind: denied ? "guard" : hitl ? "warn" : "tool",
      from,
      to: hitl ? "owner" : targetForTool(ex.tool_name, from),
      route: `${ex.agent_name} · ${ex.tool_name}`,
      badge: denied ? ex.policy_verdict : ex.risk_tier || ex.status,
      tone: denied ? "bad" : hitl ? "warn" : "ok",
      title: denied
        ? `Policy blocked ${ex.tool_name} — agent adapting`
        : `Executed ${ex.tool_name} (${ex.status})`,
      desc: summarizeTool(ex),
    });
  }

  for (const ev of (dash.events || []).slice(0, 35)) {
    const isGuard =
      ev.kind === "leak_found" ||
      ev.kind === "duplicate_bill" ||
      ev.kind === "ignored";
    const isEsc = ev.kind === "escalated";
    items.push({
      id: "ev:" + ev.id,
      ts: ev.created_at,
      kind: isGuard ? "guard" : isEsc ? "warn" : "handoff",
      from: mapAgentToNode(ev.agent),
      to: isEsc ? "owner" : nextStageAgent(ev.agent, ev.kind),
      route: ev.order_code ? `${ev.agent} · ${ev.order_code}` : ev.agent,
      badge: ev.kind.replaceAll("_", " "),
      tone: isGuard ? "bad" : isEsc ? "warn" : "ok",
      title: ev.message,
      desc: ev.order_code
        ? `Order ${ev.order_code} · Durable Temporal activity`
        : "Append-only Postgres ledger event",
    });
  }

  items.sort((a, b) => new Date(b.ts).getTime() - new Date(a.ts).getTime());
  return items.slice(0, 60);
}

export async function apiFetch<T>(
  path: string,
  opts?: RequestInit,
  token?: string
): Promise<T> {
  const headers = new Headers(opts?.headers);
  if (!headers.has("Content-Type") && opts?.body) {
    headers.set("Content-Type", "application/json");
  }
  if (token) headers.set("Authorization", `Bearer ${token}`);
  const res = await fetch(path, { ...opts, headers });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const msg =
      typeof (data as { error?: string }).error === "string"
        ? (data as { error: string }).error
        : `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return data as T;
}
