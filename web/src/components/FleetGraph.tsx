"use client";

import { useMemo } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  ReactFlow,
  type EdgeTypes,
  type NodeTypes,
} from "@xyflow/react";
import { RotateCcw } from "lucide-react";
import { AgentNode, type AgentFlowNode } from "./AgentNode";
import { HandoffEdge, type HandoffFlowEdge } from "./HandoffEdge";
import { FLEET_NODES, mapAgentToNode } from "@/lib/api";
import type {
  FleetNodeId,
  LiveOrchestrationSnapshot,
  StoryItem,
} from "@/lib/types";

export interface ActivePulse {
  from: FleetNodeId;
  to: FleetNodeId;
  label: string;
  tone: "cobalt" | "ok" | "warn" | "bad" | "violet";
  seq: number;
}

interface FleetGraphProps {
  snap: LiveOrchestrationSnapshot | null;
  storyline: StoryItem[];
  activePulse: ActivePulse | null;
  flashingNodes: Set<FleetNodeId>;
  onInspectAgent: (id: FleetNodeId) => void;
  onReplay: () => void;
}

const CANONICAL_EDGES: Array<{
  id: string;
  source: FleetNodeId;
  target: FleetNodeId;
  dashed?: boolean;
}> = [
  { id: "e-owner-manager", source: "owner", target: "manager", dashed: true },
  { id: "e-comms-manager", source: "comms", target: "manager" },
  { id: "e-manager-order", source: "manager", target: "order" },
  { id: "e-manager-ops", source: "manager", target: "ops" },
  { id: "e-manager-procurement", source: "manager", target: "procurement" },
  { id: "e-manager-finance", source: "manager", target: "finance" },
  { id: "e-comms-ops", source: "comms", target: "ops" },
  { id: "e-order-ops", source: "order", target: "ops" },
  { id: "e-ops-procurement", source: "ops", target: "procurement" },
  { id: "e-procurement-finance", source: "procurement", target: "finance" },
  { id: "e-ops-finance", source: "ops", target: "finance" },
];

const nodeTypes: NodeTypes = { agentNode: AgentNode };
const edgeTypes: EdgeTypes = { handoffEdge: HandoffEdge };

export function FleetGraph({
  snap,
  storyline,
  activePulse,
  flashingNodes,
  onInspectAgent,
  onReplay,
}: FleetGraphProps) {
  const nodes = useMemo<AgentFlowNode[]>(() => {
    const dash = snap?.dashboard;
    const sessions = snap?.sessions ?? [];
    const esc = dash?.escalations ?? [];
    const orders = dash?.orders ?? [];
    const payments = dash?.payments ?? [];
    const stock = dash?.stock ?? [];

    return FLEET_NODES.map((meta) => {
      const mySessions = sessions.filter(
        (s) => mapAgentToNode(s.agent_name) === meta.id
      );
      const running = mySessions.filter(
        (s) => s.status === "RUNNING" || s.status === "WAITING_HITL"
      );
      const myEvents = storyline.filter((i) => i.from === meta.id);
      const myEsc = esc.filter((e) => mapAgentToNode(e.agent) === meta.id);

      let active = running.length > 0 || myEvents.length > 0;
      let needsTap = myEsc.length > 0;
      let statusLine = myEvents[0]?.title ?? "Standing by for factory signals";
      let countText = `${mySessions.length} runs`;

      if (meta.id === "owner") {
        countText = `${dash?.stats?.human_taps ?? 0} taps`;
        needsTap = esc.length > 0;
        active = esc.length > 0;
        statusLine =
          esc.length > 0
            ? `${esc.length} decision waiting for your yes`
            : "All clear · zero taps needed";
      } else if (meta.id === "order") {
        const activeOrd = orders.filter(
          (o) => !["DELIVERED", "REJECTED", "CANCELLED"].includes(o.status)
        );
        countText = `${orders.length} orders`;
        if (activeOrd.length > 0) {
          active = true;
          statusLine = `${activeOrd[0].order_code} · ${activeOrd[0].quantity} ${activeOrd[0].item_name} (${activeOrd[0].current_stage || "active"})`;
        }
      } else if (meta.id === "procurement") {
        const low = stock.filter((s) => s.low_stock);
        countText = `${stock.length} SKUs`;
        if (low.length > 0) {
          active = true;
          statusLine = `${low[0].sku} low (${low[0].available_meters.toFixed(0)} m left)`;
        }
      } else if (meta.id === "finance") {
        const paid = payments.filter((p) => p.status === "PAID").length;
        countText = `${paid} UTRs`;
      }

      return {
        id: meta.id,
        type: "agentNode",
        position: meta.position,
        data: {
          id: meta.id,
          label: meta.label,
          tag: meta.tag,
          role: meta.role,
          hub: meta.hub,
          active,
          needsTap,
          statusLine,
          countText,
          flashing: flashingNodes.has(meta.id),
          onInspect: onInspectAgent,
        },
      };
    });
  }, [snap, storyline, flashingNodes, onInspectAgent]);

  const edges = useMemo<HandoffFlowEdge[]>(() => {
    return CANONICAL_EDGES.map((e) => {
      const fwd =
        activePulse &&
        activePulse.from === e.source &&
        activePulse.to === e.target;
      const rev =
        activePulse &&
        activePulse.from === e.target &&
        activePulse.to === e.source;
      const isLit = Boolean(fwd || rev);
      return {
        id: e.id,
        source: rev ? e.target : e.source,
        target: rev ? e.source : e.target,
        type: "handoffEdge",
        data: {
          active: isLit,
          label: isLit && activePulse ? activePulse.label : undefined,
          dashed: e.dashed,
          pulseSeq: activePulse?.seq,
        },
      };
    });
  }, [activePulse]);

  return (
    <div className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p className="text-sm text-[#55534D]">
          Pan, zoom, or click any agent to inspect its live sessions, governed
          tools, and policy guardrails.
        </p>
        <button
          type="button"
          onClick={onReplay}
          className="inline-flex min-h-[32px] items-center gap-1.5 rounded-full border border-[#DEDDD8] bg-white px-3.5 py-1 text-xs font-medium text-[#0E0E10] transition hover:border-[#001399] hover:text-[#001399] cursor-pointer"
        >
          <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
          Replay handoffs
        </button>
      </div>

      <div className="relative h-[480px] w-full overflow-hidden rounded-[22px] border border-[#DEDDD8] bg-[#FAF9F7] shadow-[0_4px_20px_rgba(14,14,16,0.03)]">
        <div className="pointer-events-none absolute top-3.5 left-3.5 z-10 flex max-w-[calc(100%-28px)] items-center gap-2 rounded-full border border-[#DEDDD8] bg-white/95 px-3.5 py-1.5 text-xs shadow-xs backdrop-blur">
          <span className="h-2 w-2 shrink-0 rounded-full bg-[#3347FF] kedon-dot-live" />
          <span className="shrink-0 font-[family-name:var(--font-geist-mono)] font-medium text-[#001399]">
            {activePulse
              ? `${activePulse.from.toUpperCase()} → ${activePulse.to.toUpperCase()}`
              : "FLEET READY"}
          </span>
          <span className="truncate text-[#55534D]">
            {activePulse
              ? activePulse.label
              : "Waiting for live directive, order, or Hinglish WhatsApp update"}
          </span>
        </div>

        <ReactFlow
          nodes={nodes}
          edges={edges}
          nodeTypes={nodeTypes}
          edgeTypes={edgeTypes}
          fitView
          fitViewOptions={{ padding: 0.16 }}
          minZoom={0.55}
          maxZoom={1.45}
          proOptions={{ hideAttribution: true }}
          nodesDraggable={false}
          nodesConnectable={false}
          elementsSelectable={false}
        >
          <Background
            variant={BackgroundVariant.Dots}
            gap={24}
            size={1.2}
            color="#D9D8D3"
          />
          <Controls showInteractive={false} position="bottom-right" />
        </ReactFlow>
      </div>
    </div>
  );
}
