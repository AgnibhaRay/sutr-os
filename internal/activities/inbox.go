package activities

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/AryaMajumder38/kedon-agent/internal/domain"
	"github.com/AryaMajumder38/kedon-agent/internal/ledger"
	"github.com/AryaMajumder38/kedon-agent/internal/llm"
)

// ExtractMessage persists the inbound message idempotently (Temporal-first,
// eliminating the HTTP dual-write message-loss bug) and runs the LLM layer.
// Permanent 4xx errors fail fast; transient 429/5xx errors retry with backoff
// before degrading to deterministic rules on the final attempt.
func (a *Activities) ExtractMessage(ctx context.Context, in ExtractInput) (llm.Extraction, error) {
	if a.Store != nil {
		_, _, _ = a.Store.SaveInbox(ctx, in.TenantID, in.ExternalID, in.Sender, in.Text)
	}
	tryHeartbeat(ctx, "extracting")
	e, err := a.Extractor.Extract(ctx, in.Text)
	if err != nil {
		var he *llm.HTTPError
		if errors.As(err, &he) && !he.IsRetryable() {
			return llm.Extraction{}, temporal.NewNonRetryableApplicationError(err.Error(), "LLMClientError", err)
		}
		if attempt := tryAttempt(ctx); attempt >= 3 {
			// Final attempt fallback so a prolonged LLM outage never stalls factory chatter.
			e, err = llm.RuleExtractor{}.Extract(ctx, in.Text)
			if err != nil {
				return e, err
			}
		} else {
			return e, err
		}
	}
	if a.Store != nil {
		_ = a.Store.UpdateInbox(ctx, in.TenantID, in.ExternalID, "EXTRACTED", e)
	}
	return e, nil
}

func tryHeartbeat(ctx context.Context, details any) {
	defer func() { _ = recover() }()
	activity.RecordHeartbeat(ctx, details)
}

func tryAttempt(ctx context.Context) int32 {
	defer func() { _ = recover() }()
	return activity.GetInfo(ctx).Attempt
}

// ResolveMessage grounds the extraction against the ledger: which lot, which
// order, which workflow. Fields the ledger cannot confirm lower confidence.
func (a *Activities) ResolveMessage(ctx context.Context, in ResolveInput) (Route, error) {
	e := in.Extraction
	route, err := a.resolve(ctx, in, e)
	if err != nil {
		return route, err
	}
	_ = a.Store.UpdateInbox(ctx, in.TenantID, in.ExternalID, strings.ToUpper(route.Action), map[string]any{"extraction": e, "route": route})
	_ = a.Store.RecordEvent(ctx, ledger.Event{TenantID: in.TenantID, OrderID: route.OrderID, Agent: domain.AgentInbox,
		Kind: "message_read", Message: fmt.Sprintf("Read %q from %s → %s. %s", truncate(in.Text, 90), in.Sender, route.Action, route.Reason),
		Data: e, DedupeKey: "inbox:" + in.ExternalID})
	return route, nil
}

func (a *Activities) resolve(ctx context.Context, in ResolveInput, e llm.Extraction) (Route, error) {
	switch e.Intent {
	case llm.IntentLotReturn, llm.IntentVendorBill:
		lot, conf, why, err := a.findLot(ctx, in.TenantID, e)
		if err != nil {
			return Route{}, err
		}
		if lot == nil {
			return Route{Action: RouteUnroutable, Reason: why}, nil
		}
		if e.Intent == llm.IntentLotReturn {
			if lot.Status != domain.LotIssued && lot.Status != domain.LotLate {
				return Route{Action: RouteNote, OrderID: lot.OrderID, Reason: "lot " + lot.LotCode + " is already closed"}, nil
			}
			c := minF(e.Overall, conf)
			// DDQ Finding #4: verify inbound sender matches the assigned karigar
			// (by normalized phone digits or registered name); unknown senders
			// MUST pass owner confirmation before closing lots or releasing payouts.
			if !senderMatches(in.Sender, lot.KarigarName, lot.KarigarPhone) {
				c = minF(c, 0.40)
				why = fmt.Sprintf("%s; unverified sender %q does not match assigned karigar %s (%s)", why, in.Sender, lot.KarigarName, lot.KarigarPhone)
			}
			return Route{Action: RouteLotReturn, WorkflowID: lot.WorkflowID, OrderID: lot.OrderID, Reason: why,
				Return: &domain.LotReturn{IdempotencyKey: "msg:" + in.ExternalID, LotCode: lot.LotCode, ChallanNo: e.ChallanNo,
					ReturnedUnits: e.ReturnedUnits, RejectedUnits: e.RejectedUnits, Source: "whatsapp_text",
					Confidence: c, RawText: in.Text}}, nil
		}
		if lot.Status == domain.LotIssued || lot.Status == domain.LotLate {
			return Route{Action: RouteNote, OrderID: lot.OrderID,
				Reason: "bill noted; lot " + lot.LotCode + " is still open, Kedon pays automatically when it closes"}, nil
		}
		t, err := a.Store.GetTenant(ctx, in.TenantID)
		if err != nil {
			return Route{}, err
		}
		_, phone, _ := a.Store.KarigarContact(ctx, in.TenantID, lot.KarigarID)
		return Route{Action: RouteVendorBill, OrderID: lot.OrderID, Policy: &t.Policy, Reason: why,
			WorkflowID: "pay:" + lot.LotID + ":bill:" + in.ExternalID,
			Payment: &PaymentRequest{TenantID: in.TenantID, OrderID: lot.OrderID, LotID: lot.LotID, LotCode: lot.LotCode,
				KarigarID: lot.KarigarID, KarigarName: lot.KarigarName, KarigarPhone: phone, Stage: lot.Stage,
				ChallanNo: e.ChallanNo, AmountPaise: e.AmountPaise, IdempotencyKey: "bill:" + in.ExternalID, Source: "vendor_bill"}}, nil

	case llm.IntentDeliveryConfirmed:
		if e.OrderCode == "" {
			return Route{Action: RouteUnroutable, Reason: "delivery message without an order code"}, nil
		}
		o, err := a.Store.GetOrderByCode(ctx, in.TenantID, e.OrderCode)
		if errors.Is(err, ledger.ErrNotFound) {
			return Route{Action: RouteUnroutable, Reason: "unknown order " + e.OrderCode}, nil
		}
		if err != nil {
			return Route{}, err
		}
		recv := e.ReceivedBy
		if recv == "" {
			recv = in.Sender
		}
		// DDQ Finding #4: verify delivery confirmation comes from the buyer on record
		// (or registered carrier/buyer phone); unverified senders trigger owner review
		// in DispatchWorkflow before raising the buyer invoice.
		unverified := !senderMatches(in.Sender, o.BuyerName, o.BuyerPhone)
		reason := "matched order " + o.Code
		if unverified {
			reason += fmt.Sprintf(" (unverified sender %q != buyer %s/%s; owner confirmation required)", in.Sender, o.BuyerName, o.BuyerPhone)
		}
		return Route{Action: RouteDelivery, WorkflowID: "dispatch:" + o.ID, OrderID: o.ID, Reason: reason,
			Delivery: &domain.DeliveryConfirmation{
				IdempotencyKey:   "msg:" + in.ExternalID,
				ReceivedBy:       recv,
				Proof:            in.Text,
				Sender:           in.Sender,
				UnverifiedSender: unverified,
			}}, nil

	case llm.IntentIssueReport, llm.IntentETAUpdate:
		return Route{
			Action:     RouteAgentComms,
			WorkflowID: "agent:" + in.TenantID + ":comms:" + in.ExternalID,
			Reason:     fmt.Sprintf("conversational %s from %s routed to autonomous CommsNegotiatorAgent (CaMeL UNTRUSTED_EXTERNAL)", e.Intent, in.Sender),
		}, nil
	}
	return Route{Action: RouteUnroutable, Reason: "could not understand the message"}, nil
}

// findLot resolves a lot by explicit code, or by karigar name if they have exactly one open lot.
func (a *Activities) findLot(ctx context.Context, tenantID string, e llm.Extraction) (*ledger.LotRef, float64, string, error) {
	if e.LotCode != "" {
		lot, err := a.Store.FindLot(ctx, tenantID, e.LotCode)
		if errors.Is(err, ledger.ErrNotFound) {
			return nil, 0, "no lot " + e.LotCode + " in the ledger", nil
		}
		if err != nil {
			return nil, 0, "", err
		}
		conf := 1.0
		if e.KarigarName != "" && !nameMatches(lot.KarigarName, e.KarigarName) {
			conf = 0.5 // message says Rafiq, ledger says the lot is Salma's: ask a human
			return &lot, conf, fmt.Sprintf("lot %s belongs to %s, but message names %s", lot.LotCode, lot.KarigarName, e.KarigarName), nil
		}
		return &lot, conf, "matched lot " + lot.LotCode + " (" + lot.KarigarName + ")", nil
	}
	if e.KarigarName == "" {
		return nil, 0, "no lot code or karigar name in message", nil
	}
	lot, n, err := a.Store.FindOpenLotByKarigar(ctx, tenantID, strings.Fields(e.KarigarName)[0])
	if err != nil {
		return nil, 0, "", err
	}
	switch n {
	case 0:
		return nil, 0, e.KarigarName + " has no open lots", nil
	case 1:
		return &lot, 0.85, "inferred lot " + lot.LotCode + " (only open lot for " + lot.KarigarName + ")", nil
	default:
		return &lot, 0.4, fmt.Sprintf("%s has %d open lots; guessed %s", lot.KarigarName, n, lot.LotCode), nil
	}
}

// senderMatches verifies an inbound WhatsApp sender against the registered
// counterparty (karigar or buyer). Phone-like senders (containing >=7 digits)
// must match the registered phone's normalized digits; name-like senders must
// match the registered counterparty name. Empty/"unknown" senders never match.
func senderMatches(sender, expectedName, expectedPhone string) bool {
	s := strings.TrimSpace(sender)
	if s == "" || strings.EqualFold(s, "unknown") {
		return false
	}
	sDigits := phoneDigits(s)
	if len(sDigits) >= 7 {
		eDigits := phoneDigits(expectedPhone)
		if len(eDigits) < 7 {
			return false
		}
		if len(sDigits) > 10 {
			sDigits = sDigits[len(sDigits)-10:]
		}
		if len(eDigits) > 10 {
			eDigits = eDigits[len(eDigits)-10:]
		}
		return sDigits == eDigits
	}
	return expectedName != "" && nameMatches(expectedName, s)
}

func phoneDigits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// nameMatches is true if any word of the spoken name appears in the ledger name.
func nameMatches(ledgerName, spoken string) bool {
	l := strings.ToLower(ledgerName)
	for _, w := range strings.Fields(strings.ToLower(spoken)) {
		if len(w) >= 3 && strings.Contains(l, w) {
			return true
		}
	}
	return false
}

func minF(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

func titleCase(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
