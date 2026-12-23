"use client";

import {
  BaseEdge,
  getBezierPath,
  type Edge,
  type EdgeProps,
} from "@xyflow/react";

export interface HandoffEdgeData extends Record<string, unknown> {
  active: boolean;
  label?: string;
  dashed?: boolean;
  pulseSeq?: number;
}

export type HandoffFlowEdge = Edge<HandoffEdgeData, "handoffEdge">;

export function HandoffEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  data,
}: EdgeProps<HandoffFlowEdge>) {
  const [edgePath] = getBezierPath({
    sourceX,
    sourceY,
    targetX,
    targetY,
    sourcePosition,
    targetPosition,
    curvature: 0.25,
  });

  const active = Boolean(data?.active);

  return (
    <>
      <BaseEdge
        id={id}
        path={edgePath}
        style={{
          stroke: active ? "#3347FF" : "#D9D8D3",
          strokeWidth: active ? 2.2 : 1.35,
          strokeDasharray:
            data?.dashed && !active
              ? "4 5"
              : active
                ? "7 5"
                : undefined,
          transition: "stroke 250ms ease, stroke-width 250ms ease",
        }}
        className={active ? "kedon-edge-flow" : undefined}
      />

      {active && (
        <g key={`${id}-${data?.pulseSeq ?? 0}`}>
          <circle r="5" fill="#3347FF" opacity="0.9">
            <animateMotion dur="0.95s" repeatCount="2" path={edgePath} />
          </circle>
          <circle r="2" fill="#FFFFFF">
            <animateMotion dur="0.95s" repeatCount="2" path={edgePath} />
          </circle>
        </g>
      )}
    </>
  );
}
