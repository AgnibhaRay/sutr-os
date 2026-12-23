"use client";

import { useEffect, useRef, useState } from "react";
import { X, ArrowUpRight, Loader2 } from "lucide-react";
import { apiFetch, mapAgentToNode, NODE_META_MAP, shortTime } from "@/lib/api";
import type {
  AgentSpecsResponse,
  FleetNodeId,
  LiveOrchestrationSnapshot,
  SessionBundle,
} from "@/lib/types";

interface AgentInspectorDialogProps {
  agentId: FleetNodeId | null;
  tenant: string;
  token?: string;
  snap: LiveOrchestrationSnapshot | null;
  specs: AgentSpecsResponse | null;
  onClose: () => void;
}

export function AgentInspectorDialog({
  agentId,
  tenant,
  token,
  snap,
  specs,
  onClose,
}: AgentInspectorDialogProps) {
  const dialogRef = useRef<HTMLDialogElement>(null);
  const [traces, setTraces] = useState<Record<string, SessionBundle>>({});
  const [loadingTrace, setLoadingTrace] = useState<string | null>(null);

  useEffect(() => {
    const dlg = dialogRef.current;
    if (!dlg) return;
    if (agentId) {
      if (!dlg.open) dlg.showModal();
    } else if (dlg.open) {
      dlg.close();
    }
  }, [agentId]);

  // Light-dismiss fallback for browsers without native <dialog closedby="any">
  useEffect(() => {
    const dlg = dialogRef.current;
    if (!dlg || "closedBy" in HTMLDialogElement.prototype) return;
    let pressedOutside = false;
    const isOutside = (e: PointerEvent) => {
      const r = dlg.getBoundingClientRect();
      return (
        e.clientX < r.left ||
        e.clientX > r.right ||
        e.clientY < r.top ||
        e.clientY > r.bottom
      );
    };
    const onDown = (e: PointerEvent) => {
      pressedOutside = isOutside(e);
    };
    const onUp = (e: PointerEvent) => {
      if (pressedOutside && isOutside(e)) dlg.close();
    };
    dlg.addEventListener("pointerdown", onDown);
    dlg.addEventListener("pointerup", onUp);
    return () => {
      dlg.removeEventListener("pointerdown", onDown);
      dlg.removeEventListener("pointerup", onUp);
    };
  }, []);

  const meta = agentId ? NODE_META_MAP.get(agentId) : null;
  const spec =
    agentId && specs
      ? specs.specs.find((s) => mapAgentToNode(s.name) === agentId)
      : null;
  const sessions =
    agentId && snap
      ? snap.sessions.filter((s) => mapAgentToNode(s.agent_name) === agentId)
      : [];
  const ledgerEvents =
    agentId && snap
      ? snap.dashboard.events
          .filter((e) => mapAgentToNode(e.agent) === agentId)
          .slice(0, 8)
      : [];

  async function loadTrace(wfID: string) {
    setLoadingTrace(wfID);
    try {
      const bundle = await apiFetch<SessionBundle>(
        `/v1/tenants/${encodeURIComponent(tenant)}/agent-sessions/${encodeURIComponent(wfID)}/events`,
        undefined,
        token
      );
      setTraces((prev) => ({ ...prev, [wfID]: bundle }));
    } catch {
      // ignore
    } finally {
      setLoadingTrace(null);
    }
  }

  useEffect(() => {
    if (agentId && sessions[0] && !traces[sessions[0].workflow_id]) {
      void loadTrace(sessions[0].workflow_id);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [agentId]);

  return (
    <dialog
      ref={dialogRef}
      {...({ closedby: "any" } as Record<string, string>)}
      aria-labelledby="inspector-title"
      onClose={onClose}
      className="kedon-modal m-auto w-[min(680px,calc(100dvw-32px))] max-h-[min(84dvb,760px)] overflow-hidden rounded-[22px] border border-[#DEDDD8] bg-white p-0 text-[#0E0E10] shadow-[0_24px_70px_rgba(14,14,16,0.18)] open:grid open:grid-rows-[auto_1fr_auto]"
    >
      <div className="flex items-start justify-between gap-4 border-b border-[#EFECE6] bg-[#FAF9F7] px-6 py-5">
        <div>
          <p className="font-[family-name:var(--font-geist-mono)] text-[10.5px] uppercase tracking-[0.09em] text-[#001399]">
            {meta?.tag ?? "AGENT"} · LIVE INSPECTOR
          </p>
          <h1
            id="inspector-title"
            className="mt-1 text-xl font-medium tracking-[-0.025em] text-[#0E0E10]"
          >
            {meta?.label ?? "Agent"}
          </h1>
          <p className="mt-0.5 text-sm text-[#55534D]">{meta?.role}</p>
        </div>
        <form method="dialog">
          <button
            type="submit"
            autoFocus
            aria-label="Close inspector"
            className="inline-flex h-9 w-9 items-center justify-center rounded-full border border-[#DEDDD8] bg-white text-[#55534D] transition hover:border-[#0E0E10] hover:text-[#0E0E10] cursor-pointer"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        </form>
      </div>

      <div className="kedon-scroll grid content-start gap-6 overflow-y-auto px-6 py-5">
        {spec && (
          <section>
            <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
              <h2 className="font-[family-name:var(--font-geist-mono)] text-[10.5px] uppercase tracking-[0.08em] text-[#6F6B64]">
                Governed Tools ({spec.tools.length})
              </h2>
              <span className="font-[family-name:var(--font-geist-mono)] text-[10.5px] text-[#001399]">
                Delegates to:{" "}
                {spec.can_delegate_to.length
                  ? spec.can_delegate_to.join(", ")
                  : "leaf specialist"}
              </span>
            </div>
            <div className="flex flex-wrap gap-1.5">
              {spec.tools.map((t) => {
                const isWrite = t.effective_tier === "TIER_1_AUTO_WRITE";
                const isHitl = t.effective_tier === "TIER_2_HITL";
                return (
                  <span
                    key={t.name}
                    title={`${t.effective_tier}: ${t.description}`}
                    className={[
                      "rounded-full border px-2.5 py-1 font-[family-name:var(--font-geist-mono)] text-[11px]",
                      isHitl
                        ? "border-[#B9C0F2] bg-[#E6E8F5] text-[#001399]"
                        : isWrite
                          ? "border-[#0E0E10]/20 bg-[#F2F1EE] text-[#0E0E10]"
                          : "border-[#DEDDD8] bg-white text-[#6F6B64]",
                    ].join(" ")}
                  >
                    {t.name}
                  </span>
                );
              })}
            </div>
          </section>
        )}

        <section>
          <h2 className="mb-2.5 font-[family-name:var(--font-geist-mono)] text-[10.5px] uppercase tracking-[0.08em] text-[#6F6B64]">
            Autonomous Sessions ({sessions.length})
          </h2>
          {sessions.length === 0 ? (
            <p className="rounded-2xl border border-[#EFECE6] bg-[#FAF9F7] p-4 text-sm text-[#6F6B64]">
              No autonomous LLM sessions for this agent yet — deterministic
              Temporal floor workflows handle routine execution automatically.
            </p>
          ) : (
            <div className="grid gap-3">
              {sessions.slice(0, 5).map((s) => {
                const bundle = traces[s.workflow_id];
                const isLoading = loadingTrace === s.workflow_id;
                return (
                  <div
                    key={s.workflow_id}
                    className="rounded-2xl border border-[#DEDDD8] bg-[#FAF9F7] p-4"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-[family-name:var(--font-geist-mono)] text-[11px] text-[#001399]">
                        {s.status} · {s.turns} turns ·{" "}
                        {s.total_tokens.toLocaleString()} tok
                      </span>
                      <span className="font-[family-name:var(--font-geist-mono)] text-[10.5px] text-[#8A8780]">
                        {shortTime(s.updated_at || s.created_at)}
                      </span>
                    </div>
                    <p className="mt-1.5 text-sm font-medium text-[#0E0E10]">
                      {s.goal}
                    </p>
                    {s.final_summary && (
                      <p className="mt-1 text-xs leading-relaxed text-[#55534D]">
                        {s.final_summary}
                      </p>
                    )}

                    <div className="mt-3">
                      <button
                        type="button"
                        onClick={() => void loadTrace(s.workflow_id)}
                        disabled={isLoading}
                        className="inline-flex items-center gap-1.5 rounded-full border border-[#DEDDD8] bg-white px-3 py-1 text-xs font-medium text-[#0E0E10] transition hover:border-[#001399] hover:text-[#001399] cursor-pointer"
                      >
                        {isLoading && (
                          <Loader2
                            className="h-3 w-3 animate-spin"
                            aria-hidden="true"
                          />
                        )}
                        {bundle ? "Refresh turn trace" : "Inspect turn trace"}
                      </button>
                    </div>

                    {bundle && (
                      <ol className="mt-3 grid gap-2 border-t border-[#DEDDD8] pt-3">
                        {bundle.events.map((ev) => (
                          <li
                            key={ev.seq}
                            className={[
                              "rounded-xl border px-3 py-2 text-xs",
                              ev.type === "policy.feedback"
                                ? "border-[#B9C0F2] bg-[#E6E8F5]"
                                : "border-[#EFECE6] bg-white",
                            ].join(" ")}
                          >
                            <div className="flex items-center justify-between gap-2 font-[family-name:var(--font-geist-mono)] text-[10px]">
                              <span className="text-[#001399]">{ev.title}</span>
                              <span className="text-[#8A8780]">
                                {ev.policy_verdict || ev.status || ""}
                              </span>
                            </div>
                            {ev.content && (
                              <p className="mt-1 text-[#55534D]">{ev.content}</p>
                            )}
                          </li>
                        ))}
                      </ol>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </section>

        {ledgerEvents.length > 0 && (
          <section>
            <h2 className="mb-2.5 font-[family-name:var(--font-geist-mono)] text-[10.5px] uppercase tracking-[0.08em] text-[#6F6B64]">
              Recent Ledger Events
            </h2>
            <ul className="divide-y divide-[#EFECE6] rounded-2xl border border-[#DEDDD8] bg-white px-4">
              {ledgerEvents.map((ev) => (
                <li key={ev.id} className="py-2.5 text-xs">
                  <div className="flex items-center justify-between gap-2 font-[family-name:var(--font-geist-mono)] text-[10px] text-[#8A8780]">
                    <span className="uppercase text-[#001399]">
                      {ev.agent} · {ev.kind.replaceAll("_", " ")}
                    </span>
                    <span>{shortTime(ev.created_at)}</span>
                  </div>
                  <p className="mt-0.5 text-[#0E0E10]">{ev.message}</p>
                </li>
              ))}
            </ul>
          </section>
        )}
      </div>

      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[#EFECE6] bg-[#FAF9F7] px-6 py-3.5 text-xs text-[#6F6B64]">
        <span className="font-[family-name:var(--font-geist-mono)]">
          Live Temporal + Postgres state
        </span>
        <a
          href={
            sessions[0]
              ? `http://127.0.0.1:8080/agents#session=${encodeURIComponent(sessions[0].workflow_id)}`
              : "http://127.0.0.1:8080/agents"
          }
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1 font-medium text-[#001399] hover:underline"
        >
          Open raw Agent Harness
          <ArrowUpRight className="h-3.5 w-3.5" aria-hidden="true" />
        </a>
      </div>
    </dialog>
  );
}
