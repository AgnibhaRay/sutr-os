package workflow

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/kedon-agent/internal/activities"
	"github.com/AryaMajumder38/kedon-agent/internal/agent"
	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/policy"
)

// LotInput starts a Work-order agent for one lot.
type LotInput struct {
	activities.LotContext
	UnitPricePaise int64 `json:"unit_price_paise"`
}

// LotResult is what the Work-order agent hands back to the Order agent.
type LotResult struct {
	LotCode   string                `json:"lot_code"`
	Karigar   string                `json:"karigar"`
	Status    string                `json:"status"`
	PiecesOut int                   `json:"pieces_out"`
	Recon     domain.Reconciliation `json:"recon"`
	PaidPaise int64                 `json:"paid_paise"`
	Chases    int                   `json:"chases"`
}

// LotState is queryable live.
type LotState struct {
	Status    string  `json:"status"`
	Issued    float64 `json:"issued"`
	Returned  float64 `json:"returned"`
	Rejected  float64 `json:"rejected"`
	Chases    int     `json:"chases"`
	WaitingOn string  `json:"waiting_on,omitempty"`
	timeline
}

// LotWorkflow is the Work-order agent: issue the lot, wait (durably) for it to
// come back, chase the karigar when late, reconcile every meter, then pay.
func LotWorkflow(ctx workflow.Context, in LotInput) (LotResult, error) {
	ctx = withTenantPriority(withActivityDefaults(ctx), in.TenantID, 3)
	p, s, l := in.Policy, in.Stage, in.Lot
	st := &LotState{Status: domain.LotIssued, Issued: l.Units}
	if err := workflow.SetQueryHandler(ctx, QueryState, func() (*LotState, error) { return st, nil }); err != nil {
		return LotResult{}, err
	}

	if err := workflow.ExecuteActivity(ctx, acts.IssueLot, in.LotContext).Get(ctx, nil); err != nil {
		return LotResult{}, err
	}
	st.add(ctx, domain.AgentWork, "Issued %s to %s", domain.FormatUnits(l.Units, s.Unit), l.KarigarName)

	returns := workflow.GetSignalChannel(ctx, SignalLotReturn)
	reassignCh := workflow.GetSignalChannel(ctx, SignalReassignLot)
	splitCh := workflow.GetSignalChannel(ctx, SignalSplitLot)
	reassignUpdateCh := workflow.NewBufferedChannel(ctx, 2)
	lotClosed := false
	var splitChildFutures []workflow.ChildWorkflowFuture
	// Synchronous validated Update for live karigar reassignment (rejects closed lots before writing history).
	_ = workflow.SetUpdateHandlerWithOptions(
		ctx,
		UpdateReassignLot,
		func(uctx workflow.Context, req domain.ReassignLotRequest) (string, error) {
			reassignUpdateCh.SendAsync(req)
			return req.ToKarigarName, nil
		},
		workflow.UpdateHandlerOptions{
			Validator: func(req domain.ReassignLotRequest) error {
				if lotClosed {
					return errors.New("lot already closed; cannot reassign")
				}
				if req.ToKarigarID == "" || req.ToKarigarName == "" {
					return errors.New("target karigar id and name required")
				}
				return nil
			},
		},
	)
	seen := map[string]bool{}
	deadline := l.SLADueAt
	chasesThisRound, totalChases, lateRound := 0, 0, 0
	lastChallan := ""
	status := domain.LotCompleted

	applyReturn := func(raw domain.LotReturn) error {
		r, ok, err := vetReturn(ctx, in, raw, st, seen)
		if err != nil || !ok {
			return err
		}
		var b activities.Balance
		if err := workflow.ExecuteActivity(ctx, acts.RecordReturn, activities.RecordReturnInput{LotContext: in.LotContext, Return: r}).Get(ctx, &b); err != nil {
			return err
		}
		st.Issued, st.Returned, st.Rejected = b.Issued, b.Returned, b.Rejected // the ledger is the truth
		if r.ChallanNo != "" {
			lastChallan = r.ChallanNo
		}
		st.add(ctx, domain.AgentFabric, "Back: %s good, %s rejected", domain.FormatUnits(b.Returned, s.Unit), domain.FormatUnits(b.Rejected, s.Unit))
		return nil
	}

wait:
	for !domain.Reconcile(st.Issued, st.Returned, st.Rejected, s.TolerancePct).Complete {
		timerCtx, cancel := workflow.WithCancel(ctx)
		d := deadline.Sub(workflow.Now(ctx))
		if d < time.Second {
			d = time.Second
		}
		var ret *domain.LotReturn
		var reassign *domain.ReassignLotRequest
		var splitNotice *domain.SplitLotNotice
		fired := false
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(returns, func(c workflow.ReceiveChannel, _ bool) {
			var r domain.LotReturn
			c.Receive(ctx, &r)
			ret = &r
		})
		sel.AddReceive(reassignUpdateCh, func(c workflow.ReceiveChannel, _ bool) {
			var req domain.ReassignLotRequest
			c.Receive(ctx, &req)
			reassign = &req
		})
		sel.AddReceive(reassignCh, func(c workflow.ReceiveChannel, _ bool) {
			var req domain.ReassignLotRequest
			c.Receive(ctx, &req)
			reassign = &req
		})
		sel.AddReceive(splitCh, func(c workflow.ReceiveChannel, _ bool) {
			var notice domain.SplitLotNotice
			c.Receive(ctx, &notice)
			splitNotice = &notice
		})
		sel.AddFuture(workflow.NewTimer(timerCtx, d), func(f workflow.Future) { fired = f.Get(ctx, nil) == nil })
		sel.Select(ctx)
		cancel()
		// Critical: exit immediately on workflow/parent cancellation instead of spinning.
		if ctx.Err() != nil {
			return LotResult{}, ctx.Err()
		}

		switch {
		case splitNotice != nil:
			// DDQ Finding #3: reduce parent issued balance and spawn child LotWorkflow
			// inside this execution tree so OrderWorkflow receives full split output.
			skey := "split:" + splitNotice.IdempotencyKey
			if seen[skey] {
				continue
			}
			seen[skey] = true
			if splitNotice.NewIssued > 0 {
				st.Issued = splitNotice.NewIssued
				in.Lot.Units = splitNotice.NewIssued
			} else if splitNotice.MoveUnits > 0 {
				st.Issued = math.Max(0, st.Issued-splitNotice.MoveUnits)
				in.Lot.Units = st.Issued
			}
			if splitNotice.NewPiecesIn > 0 {
				in.Lot.PiecesIn = splitNotice.NewPiecesIn
				l.PiecesIn = splitNotice.NewPiecesIn
			}
			l = in.Lot
			st.add(ctx, domain.AgentOps, "Split %.0f %s → %s (%s); remaining issued now %s",
				splitNotice.MoveUnits, s.Unit, splitNotice.ChildLot.LotCode, splitNotice.ChildLot.KarigarName, domain.FormatUnits(st.Issued, s.Unit))
			if splitNotice.ChildLot.WorkflowID != "" {
				cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: splitNotice.ChildLot.WorkflowID})
				childIn := LotInput{
					LotContext: activities.LotContext{
						TenantID: in.TenantID, OrderID: in.OrderID, OrderCode: in.OrderCode,
						ItemName: in.ItemName, Stage: in.Stage, Lot: splitNotice.ChildLot, Policy: in.Policy,
					},
					UnitPricePaise: in.UnitPricePaise,
				}
				splitChildFutures = append(splitChildFutures, workflow.ExecuteChildWorkflow(cctx, LotWorkflow, childIn))
			}

		case reassign != nil:
			rkey := reassign.IdempotencyKey
			if rkey == "" {
				rkey = fmt.Sprintf("%s:%s:%d", l.LotID, reassign.ToKarigarID, workflow.Now(ctx).Unix())
			}
			if seen["reassign:"+rkey] {
				continue
			}
			seen["reassign:"+rkey] = true
			reason := reassign.Reason
			if reason == "" {
				reason = "reassigned by manager"
			}
			if err := workflow.ExecuteActivity(ctx, acts.ReassignLotKarigar, activities.ReassignLotInput{
				TenantID:        in.TenantID,
				LotID:           l.LotID,
				NewKarigarID:    reassign.ToKarigarID,
				NewKarigarName:  reassign.ToKarigarName,
				NewKarigarPhone: reassign.ToKarigarPhone,
				Reason:          reason,
				IdempotencyKey:  rkey,
			}).Get(ctx, nil); err != nil {
				return LotResult{}, err
			}
			oldKarigar := l.KarigarName
			in.Lot.KarigarID = reassign.ToKarigarID
			in.Lot.KarigarName = reassign.ToKarigarName
			in.Lot.KarigarPhone = reassign.ToKarigarPhone
			l = in.Lot
			st.Status = domain.LotIssued
			chasesThisRound = 0
			deadline = workflow.Now(ctx).Add(p.Days(s.SLADays))
			msg := fmt.Sprintf("Reassigned lot %s from %s → %s (%s). SLA reset to %d days.", l.LotCode, oldKarigar, l.KarigarName, reason, s.SLADays)
			st.add(ctx, domain.AgentPeople, "%s", msg)
			publishContext(ctx, activities.PublishContextInput{
				TenantID:    in.TenantID,
				Scope:       "lot:" + l.LotCode,
				Key:         "reassignment",
				AuthorAgent: domain.AgentPeople,
				Severity:    "INFO",
				Summary:     msg,
				Data:        map[string]any{"lot_code": l.LotCode, "from_karigar": oldKarigar, "to_karigar": l.KarigarName, "reason": reason},
			})
			postAgentMsg(ctx, activities.AgentMessageInput{
				TenantID:  in.TenantID,
				ThreadID:  "lot:" + l.LotCode,
				FromAgent: domain.AgentPeople,
				ToAgent:   domain.AgentWork,
				Topic:     "reassign",
				Body:      msg,
				Payload:   map[string]any{"lot_code": l.LotCode, "from_karigar": oldKarigar, "to_karigar": l.KarigarName, "reason": reason},
				DedupeKey: "msg:reassign:" + rkey,
			})

		case ret != nil:
			if err := applyReturn(*ret); err != nil {
				return LotResult{}, err
			}

		case fired && chasesThisRound < p.MaxChases:
			chasesThisRound++
			totalChases++
			st.Status, st.Chases = domain.LotLate, totalChases
			if err := workflow.ExecuteActivity(ctx, acts.ChaseKarigar, activities.ChaseInput{LotContext: in.LotContext, ChaseNo: totalChases}).Get(ctx, nil); err != nil {
				return LotResult{}, err
			}
			st.add(ctx, domain.AgentWork, "Late. Reminder %d sent to %s", totalChases, l.KarigarName)
			deadline = workflow.Now(ctx).Add(p.Day())

		case fired:
			lateRound++
			if workflow.GetVersion(ctx, "lot-bus-comms", workflow.DefaultVersion, 1) >= 1 {
				detail := fmt.Sprintf("Lot %s (%s, %s) is late after %d reminders: %s of %s back.",
					l.LotCode, l.KarigarName, s.Name, totalChases,
					domain.FormatUnits(st.Returned+st.Rejected, s.Unit), domain.FormatUnits(st.Issued, s.Unit))
				publishContext(ctx, activities.PublishContextInput{
					TenantID:    in.TenantID,
					Scope:       "lot:" + l.LotCode,
					Key:         "delay_alert",
					AuthorAgent: domain.AgentWork,
					Severity:    "WARN",
					Summary:     detail,
					Data:        map[string]any{"lot_code": l.LotCode, "karigar": l.KarigarName, "stage": s.Name, "chases": totalChases},
				})
				postAgentMsg(ctx, activities.AgentMessageInput{
					TenantID:  in.TenantID,
					ThreadID:  "lot:" + l.LotCode,
					FromAgent: domain.AgentWork,
					ToAgent:   domain.AgentSupervisor,
					Topic:     "lot_delayed",
					Body:      detail,
					Payload:   map[string]any{"lot_code": l.LotCode, "karigar": l.KarigarName, "stage": s.Name, "chases": totalChases},
					DedupeKey: fmt.Sprintf("lot-delayed:%s:%d", l.LotID, lateRound),
				})
				notifyManager(ctx, in.TenantID, SupervisorEvent{
					Kind:   "lot_delayed",
					Entity: l.LotCode,
					Detail: detail,
					Key:    fmt.Sprintf("lot-delayed:%s:%d", l.LotID, lateRound),
				})
			}
			// Agent-first autonomous recovery (v3): invoke ProductionOpsAgent to inspect
			// lot balance, karigar capacity/rework, and memories — if it autonomously
			// reassigns or splits the lot within policy (WritesExecuted > 0), keep
			// running with ZERO human interruption!
			question := fmt.Sprintf("Lot %s (%s, %s) is still late after %d reminders: %s of %s back. Give 2 more days, or close it short?",
				l.LotCode, l.KarigarName, s.Name, totalChases, domain.FormatUnits(st.Returned+st.Rejected, s.Unit), domain.FormatUnits(st.Issued, s.Unit))
			var triageCtx any
			recoveredAutonomously := false
			if workflow.GetVersion(ctx, "lot-autonomous-ops-v3", workflow.DefaultVersion, 1) >= 1 {
				opsIn := AgentMissionInput{
					TenantID:  in.TenantID,
					AgentName: domain.AgentOps,
					Goal: fmt.Sprintf("Lot %s (%s stage, role=%s) with %s is overdue after %d reminders (%s returned of %s issued). Call get_lot, list_karigars(role=%q), and recall_memories. If a healthy backup karigar within rework cap is available, autonomously reassign_lot_cas or split_lot_cas; otherwise explain why owner intervention is required.",
						l.LotCode, s.Name, s.Role, l.KarigarName, totalChases,
						domain.FormatUnits(st.Returned+st.Rejected, s.Unit), domain.FormatUnits(st.Issued, s.Unit), s.Role),
					SenderRole: "system",
					ThreadID:   "lot:" + l.LotCode,
					TaintLevel: policy.TaintTrusted,
				}
				wfID := fmt.Sprintf("agent:%s:ops:late:%s:%d", in.TenantID, l.LotID, lateRound)
				var opsRes AgentMissionResult
				var opsErr error
				if workflow.GetVersion(ctx, "lot-ops-preempt-on-return", workflow.DefaultVersion, 1) >= 1 {
					// Never let an overdue ops investigation / owner escalation block a
					// real fabric return arriving from the karigar: race opsFut against
					// SignalLotReturn and cancel the stale ops child immediately on return.
					opsCancelCtx, cancelOps := workflow.WithCancel(ctx)
					opsCtx := workflow.WithChildOptions(opsCancelCtx, workflow.ChildWorkflowOptions{WorkflowID: wfID})
					opsFut := workflow.ExecuteChildWorkflow(opsCtx, AutonomousAgentWorkflow, opsIn)
					var preemptRet *domain.LotReturn
					opsDone := false
					opsSel := workflow.NewSelector(ctx)
					opsSel.AddFuture(opsFut, func(f workflow.Future) {
						opsErr = f.Get(ctx, &opsRes)
						opsDone = true
					})
					opsSel.AddReceive(returns, func(c workflow.ReceiveChannel, _ bool) {
						var r domain.LotReturn
						c.Receive(ctx, &r)
						preemptRet = &r
					})
					opsSel.Select(ctx)
					if preemptRet != nil && !opsDone {
						cancelOps()
						if err := applyReturn(*preemptRet); err != nil {
							return LotResult{}, err
						}
						chasesThisRound = 0
						deadline = workflow.Now(ctx).Add(p.Day())
						continue wait
					}
					cancelOps()
				} else {
					opsCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: wfID})
					opsErr = workflow.ExecuteChildWorkflow(opsCtx, AutonomousAgentWorkflow, opsIn).Get(ctx, &opsRes)
				}
				if opsErr == nil && opsRes.Status == "COMPLETED" {
					triageCtx = opsRes
					if opsRes.WritesExecuted > 0 {
						recoveredAutonomously = true
						chasesThisRound = 0
						deadline = workflow.Now(ctx).Add(p.Days(2))
						st.add(ctx, domain.AgentOps, "Autonomous recovery executed (%d writes): %s", opsRes.WritesExecuted, opsRes.FinalAnswer)
						note(ctx, in.TenantID, in.OrderID, domain.AgentOps, "autonomous_recovery",
							fmt.Sprintf("ProductionOpsAgent recovered late lot %s autonomously: %s", l.LotCode, opsRes.FinalAnswer),
							fmt.Sprintf("ops-recover:%s:%d", l.LotID, lateRound))
					} else if opsRes.FinalAnswer != "" {
						question = fmt.Sprintf("%s [ProductionOpsAgent analysis: %s]", question, opsRes.FinalAnswer)
					}
				}
			}
			if recoveredAutonomously {
				continue wait
			}
			// Safe deployment gate: v1 Triage fallback when Ops agent could not auto-recover.
			if workflow.GetVersion(ctx, "lot-exception-triage", workflow.DefaultVersion, 1) >= 1 {
				var prop agent.TriageProposal
				if err := workflow.ExecuteActivity(withLLMOptions(ctx, in.TenantID), acts.TriageLateLot, activities.TriageInput{
					LotContext: in.LotContext, Returned: st.Returned, Rejected: st.Rejected, Chases: totalChases,
				}).Get(ctx, &prop); err == nil && prop.Reason != "" {
					question = fmt.Sprintf("%s [Triage Agent recommends %q: %s]", question, prop.Action, prop.Reason)
					triageCtx = prop
				}
			}
			dec, err := askOwner(ctx, p, activities.EscalateInput{
				TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentWork, Kind: "lot_late",
				Question:  question,
				Options:   []string{domain.DecisionExtend, domain.DecisionCloseShort},
				Context:   triageCtx,
				DedupeKey: fmt.Sprintf("lot-late:%s:%d", l.LotID, lateRound),
			}, &st.WaitingOn)
			if err != nil {
				return LotResult{}, err
			}
			if dec.Decision == domain.DecisionCloseShort {
				// DDQ Finding #2: drain any returns that arrived while waiting on
				// the owner's decision so returned goods & worker wages are never lost!
				for {
					var queued domain.LotReturn
					if !returns.ReceiveAsync(&queued) {
						break
					}
					if err := applyReturn(queued); err != nil {
						return LotResult{}, err
					}
				}
				if domain.Reconcile(st.Issued, st.Returned, st.Rejected, s.TolerancePct).Complete {
					status = domain.LotCompleted
				} else {
					status = domain.LotShortClosed
				}
				break wait
			}
			chasesThisRound = 0
			deadline = workflow.Now(ctx).Add(p.Days(2))
			note(ctx, in.TenantID, in.OrderID, domain.AgentWork, "extended",
				fmt.Sprintf("Owner gave %s 2 more days on lot %s.", l.KarigarName, l.LotCode), fmt.Sprintf("extend:%s:%d", l.LotID, lateRound))
		}
	}

	// Reconcile from the ledger — deterministic arithmetic, never an LLM.
	recon := domain.Reconcile(st.Issued, st.Returned, st.Rejected, s.TolerancePct)
	piecesOut := domain.PiecesOut(s, l.PiecesIn, recon)
	shortValue := int64(math.Round(recon.ShortUnits * float64(domain.UnitValuePaise(p, s, in.UnitPricePaise))))
	rejectValue := int64(math.Round(recon.Rejected * float64(s.RatePaise)))
	if err := workflow.ExecuteActivity(ctx, acts.CloseLot, activities.CloseLotInput{
		LotContext: in.LotContext, Recon: recon, PiecesOut: piecesOut, Status: status,
		ShortValuePaise: shortValue, RejectedValuePaise: rejectValue,
	}).Get(ctx, nil); err != nil {
		return LotResult{}, err
	}
	lotClosed = true
	st.Status = status
	res := LotResult{LotCode: l.LotCode, Karigar: l.KarigarName, Status: status, PiecesOut: piecesOut, Recon: recon, Chases: totalChases}

	// Distill long-term episodic memory for future Triage & Comms agents (version-gated).
	if workflow.GetVersion(ctx, "lot-episodic-memory", workflow.DefaultVersion, 1) >= 1 {
		if totalChases > 0 || recon.ShortUnits > 0 || recon.Rejected > 0 {
			fact := fmt.Sprintf("Lot %s (%s): %d chases, %s short, %s rejected.",
				l.LotCode, s.Name, totalChases, domain.FormatUnits(recon.ShortUnits, s.Unit), domain.FormatUnits(recon.Rejected, s.Unit))
			_ = workflow.ExecuteActivity(ctx, acts.RememberFact, activities.RememberInput{
				TenantID: in.TenantID, OrderID: in.OrderID, EntityType: "karigar",
				EntityID: l.KarigarName, EntityName: l.KarigarName,
				Fact: fact, FactHash: "lot-outcome:" + l.LotID, Confidence: 0.95,
			}).Get(ctx, nil)
		}
	}

	// Finance agent pays for good work only.
	if payout := domain.Payout(s, recon); payout > 0 {
		var pr PaymentResult
		pctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "pay:" + l.LotID})
		if err := workflow.ExecuteChildWorkflow(pctx, PaymentWorkflow, PaymentInput{Policy: p, Request: activities.PaymentRequest{
			TenantID: in.TenantID, OrderID: in.OrderID, LotID: l.LotID, LotCode: l.LotCode, KarigarID: l.KarigarID,
			KarigarName: l.KarigarName, KarigarPhone: l.KarigarPhone, Stage: s.Name, ChallanNo: lastChallan,
			AmountPaise: payout, IdempotencyKey: "pay:" + l.LotID + ":" + s.Name, Source: "lot_close",
		}}).Get(ctx, &pr); err != nil {
			return LotResult{}, err
		}
		res.PaidPaise = pr.PaidPaise
	}

	// Await any split child LotWorkflows carved off this lot so OrderWorkflow
	// receives the combined stage output and never stalls.
	for _, cf := range splitChildFutures {
		var childRes LotResult
		if err := cf.Get(ctx, &childRes); err != nil {
			return LotResult{}, err
		}
		res.PiecesOut += childRes.PiecesOut
		res.PaidPaise += childRes.PaidPaise
	}
	return res, nil
}

// vetReturn applies the factory's trust policy to what the LLM read. Low
// confidence or impossible numbers go to the owner; everything else flows.
func vetReturn(ctx workflow.Context, in LotInput, r domain.LotReturn, st *LotState, seen map[string]bool) (domain.LotReturn, bool, error) {
	if seen[r.IdempotencyKey] {
		return r, false, nil // duplicate webhook
	}
	seen[r.IdempotencyKey] = true
	s, l := in.Stage, in.Lot
	var why []string
	if r.Confidence < in.Policy.ConfidenceFloor {
		why = append(why, fmt.Sprintf("I'm only %.0f%% sure I read it right", r.Confidence*100))
	}
	if r.ReturnedUnits+r.RejectedUnits <= 0 {
		why = append(why, "I couldn't find a quantity")
	}
	if st.Returned+st.Rejected+r.ReturnedUnits+r.RejectedUnits > st.Issued*1.02+0.01 {
		why = append(why, fmt.Sprintf("that's more than the %s issued", domain.FormatUnits(st.Issued, s.Unit)))
	}
	if len(why) == 0 {
		return r, true, nil
	}
	quoted := r.RawText
	if quoted == "" {
		quoted = "(no text)"
	}
	d, err := askOwner(ctx, in.Policy, activities.EscalateInput{
		TenantID: in.TenantID, OrderID: in.OrderID, Agent: domain.AgentInbox, Kind: "confirm_return",
		Question: fmt.Sprintf("Message: %q. I read: lot %s, %s back, %s rejected. But %s. Is this right?",
			quoted, l.LotCode, domain.FormatUnits(r.ReturnedUnits, s.Unit), domain.FormatUnits(r.RejectedUnits, s.Unit), strings.Join(why, "; ")),
		Options: []string{domain.DecisionConfirm, domain.DecisionReject}, Context: r,
		DedupeKey: "confirm:" + l.LotID + ":" + r.IdempotencyKey,
	}, &st.WaitingOn)
	if err != nil {
		return r, false, err
	}
	if d.Decision != domain.DecisionConfirm {
		note(ctx, in.TenantID, in.OrderID, domain.AgentInbox, "ignored",
			fmt.Sprintf("Owner rejected my reading for lot %s; nothing recorded.", l.LotCode), "ignored:"+r.IdempotencyKey)
		return r, false, nil
	}
	if c := d.Correction; c != nil {
		r.ReturnedUnits, r.RejectedUnits = c.ReturnedUnits, c.RejectedUnits
	}
	r.Confidence, r.Source = 1, r.Source+"+owner"
	return r, true, nil
}
