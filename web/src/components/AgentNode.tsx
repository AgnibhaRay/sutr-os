"use client";

import { Handle, Position, type Node, type NodeProps } from "@xyflow/react";
import { motion } from "motion/react";
import type { FleetNodeId } from "@/lib/types";

export interface AgentNodeData extends Record<string, unknown> {
  id: FleetNodeId;
  label: string;
  tag: string;
  role: string;
  hub?: boolean;
  active: boolean;
  needsTap: boolean;
  statusLine: string;
  countText: string;
  flashing: boolean;
  onInspect: (id: FleetNodeId) => void;
}

export type AgentFlowNode = Node<AgentNodeData, "agentNode">;

export function AgentNode({ data }: NodeProps<AgentFlowNode>) {
  return (
    <div className="relative">
      <Handle
        type="target"
        position={Position.Top}
        className="!h-2 !w-2 !border-[#3347FF] !bg-white !opacity-0"
      />
      <Handle
        type="source"
        position={Position.Bottom}
        className="!h-2 !w-2 !border-[#3347FF] !bg-white !opacity-0"
      />
      <Handle
        type="source"
        id="right"
        position={Position.Right}
        className="!h-2 !w-2 !border-[#3347FF] !bg-white !opacity-0"
      />
      <Handle
        type="target"
        id="left"
        position={Position.Left}
        className="!h-2 !w-2 !border-[#3347FF] !bg-white !opacity-0"
      />

      <motion.button
        type="button"
        onClick={() => data.onInspect(data.id)}
        animate={data.flashing ? { scale: [1, 1.03, 1] } : { scale: 1 }}
        transition={{ duration: 0.45, ease: "easeOut" }}
        aria-label={`${data.label} — ${data.role}. Open live inspector`}
        className={[
          "nopan nodrag flex flex-col gap-1.5 rounded-[18px] border p-3.5 text-left transition-all duration-200 cursor-pointer",
          data.hub ? "w-[238px]" : "w-[214px]",
          data.needsTap
            ? "border-[#B9C0F2] bg-[#E6E8F5] shadow-[0_6px_22px_rgba(0,19,153,0.10)]"
            : data.active || data.flashing
              ? "border-[#3347FF]/60 bg-white shadow-[0_8px_28px_rgba(51,71,255,0.12)]"
              : "border-[#DEDDD8] bg-white shadow-[0_2px_10px_rgba(14,14,16,0.03)] hover:border-[#B9C0F2]",
        ].join(" ")}
      >
        <div className="flex items-center justify-between gap-2">
          <span className="truncate text-[15px] font-medium tracking-[-0.02em] text-[#0E0E10]">
            {data.label}
          </span>
          <span
            className={[
              "inline-block h-2 w-2 shrink-0 rounded-full",
              data.active || data.needsTap || data.flashing
                ? "bg-[#3347FF] kedon-dot-live"
                : "bg-[#CFC7B5]",
            ].join(" ")}
            aria-hidden="true"
          />
        </div>

        <p className="line-clamp-2 min-h-[2.3em] font-[family-name:var(--font-geist-mono)] text-[10px] uppercase leading-relaxed tracking-[0.06em] text-[#001399]">
          {data.statusLine}
        </p>

        <div className="mt-0.5 flex items-center justify-between gap-2 border-t border-[#EFECE6] pt-1.5 text-[11px] text-[#6F6B64]">
          <span className="truncate">{data.role.split(",")[0]}</span>
          <span className="shrink-0 font-[family-name:var(--font-geist-mono)] text-[10px] text-[#8A8780]">
            {data.countText}
          </span>
        </div>
      </motion.button>
    </div>
  );
}
