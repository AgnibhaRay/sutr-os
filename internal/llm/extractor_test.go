package llm

import (
	"context"
	"testing"
)

func TestRuleExtractor_Hinglish(t *testing.T) {
	tests := []struct {
		text                string
		intent              Intent
		lot, order, challan string
		returned, rejected  float64
		amount              int64
		autonomous          bool // overall confidence >= 0.8
	}{
		{text: "Rafiq ne M0052 ke 110 kurte wapas diye", intent: IntentLotReturn, lot: "M0052", returned: 110, autonomous: true},
		{text: "Salma ne M0053 ke 88 kurte wapas diye, 2 kharab", intent: IntentLotReturn, lot: "M0053", returned: 88, rejected: 2, autonomous: true},
		{text: "Maa Tara Dyeing: lot M0051 ka 316.00 m kapda dye hoke wapas bhej diya, challan 2241",
			intent: IntentLotReturn, lot: "M0051", challan: "2241", returned: 316, autonomous: true},
		{text: "Nasreen: M0057 wapas bhej diya, 92 ke aas paas", intent: IntentLotReturn, lot: "M0057", returned: 92, autonomous: false},
		{text: "Maa Tara Dyeing ka bill: lot M0051 dyeing, challan 2241, ₹12,160 payment kar dijiye",
			intent: IntentVendorBill, lot: "M0051", challan: "2241", amount: 12_160_00, autonomous: true},
		{text: "K1001 ka maal mil gaya, sab theek hai", intent: IntentDeliveryConfirmed, order: "K1001", autonomous: true},
		{text: "Rafiq ne kuch kurte wapas diye", intent: IntentLotReturn, autonomous: false},
		{text: "Bhaiya sewing machine toot gayi, sirf 40 piece kal tak de paunga, baaki 60 kisi aur ko shift kar do", intent: IntentIssueReport, autonomous: true},
		{text: "Lot M0065 314m dyed ready bhej diya challan 8812", intent: IntentLotReturn, lot: "M0065", challan: "8812", returned: 314, autonomous: true},
		{text: "nahi ho raha", intent: IntentIssueReport, autonomous: true},
		{text: "kal baat karte hain", intent: IntentUnknown, autonomous: false},
	}
	for _, tc := range tests {
		e, err := RuleExtractor{}.Extract(context.Background(), tc.text)
		if err != nil {
			t.Fatal(err)
		}
		if e.Intent != tc.intent || e.LotCode != tc.lot || e.OrderCode != tc.order || e.ChallanNo != tc.challan ||
			e.ReturnedUnits != tc.returned || e.RejectedUnits != tc.rejected || e.AmountPaise != tc.amount {
			t.Errorf("%q\n got %+v", tc.text, e)
		}
		if got := e.Overall >= 0.8; got != tc.autonomous {
			t.Errorf("%q: overall=%.2f, autonomous=%v want %v", tc.text, e.Overall, got, tc.autonomous)
		}
	}
}

func TestValidate_HallucinationGuard(t *testing.T) {
	// A model "reads" 120 kurtas from a message that says 110: confidence is capped
	// so the Work-order agent will ask the owner instead of recording a fake number.
	e := Extraction{Intent: IntentLotReturn, LotCode: "M0052", ReturnedUnits: 120,
		Confidence: map[string]float64{"intent": 0.99, "lot": 0.99, "returned_units": 0.98}}
	got := Validate(e, "Rafiq ne M0052 ke 110 kurte wapas diye")
	if got.Overall > 0.3 {
		t.Fatalf("invented number must cap confidence, got overall %.2f", got.Overall)
	}
	e.ReturnedUnits = 110
	if got := Validate(e, "Rafiq ne M0052 ke 110 kurte wapas diye"); got.Overall < 0.98 {
		t.Fatalf("grounded number keeps confidence, got %.2f", got.Overall)
	}
	e.LotCode = "M9999"
	if got := Validate(e, "Rafiq ne M0052 ke 110 kurte wapas diye"); got.Overall > 0.3 {
		t.Fatalf("invented lot code must cap confidence, got %.2f", got.Overall)
	}
}

type failing struct{}

func (failing) Extract(context.Context, string) (Extraction, error) {
	return Extraction{}, context.DeadlineExceeded
}

func TestChain_FallsBackWhenModelIsDown(t *testing.T) {
	e, err := Chain{Primary: failing{}, Fallback: RuleExtractor{}}.Extract(context.Background(), "Rafiq ne M0052 ke 110 kurte wapas diye")
	if err != nil || e.Extractor != "rules" || e.ReturnedUnits != 110 {
		t.Fatalf("expected rule fallback, got %+v %v", e, err)
	}
}

func TestValidate_TokenBoundaryRejectsSubstringMatches(t *testing.T) {
	raw := "Lot M0051 challan 224198 returned 10 pcs"
	for _, bogus := range []float64{51, 98, 224, 2} {
		e := Extraction{
			Intent: IntentLotReturn, LotCode: "M0051", ReturnedUnits: bogus,
			Confidence: map[string]float64{"intent": 0.99, "lot": 0.99, "returned_units": 0.99},
		}
		got := Validate(e, raw)
		if got.Overall > 0.3 {
			t.Fatalf("substring hallucination %.0f inside %q must cap confidence, got %.2f", bogus, raw, got.Overall)
		}
	}
	grounded := Validate(Extraction{
		Intent: IntentLotReturn, LotCode: "M0051", ReturnedUnits: 10,
		Confidence: map[string]float64{"intent": 0.99, "lot": 0.99, "returned_units": 0.99},
	}, raw)
	if grounded.Overall < 0.95 {
		t.Fatalf("exact quantity token 10 must preserve confidence, got %.2f", grounded.Overall)
	}
}

func TestValidate_HallucinatedRejectedUnitsCapsOverallConfidence(t *testing.T) {
	e := Extraction{
		Intent: IntentLotReturn, LotCode: "M0052", ReturnedUnits: 100, RejectedUnits: 5,
		Confidence: map[string]float64{"intent": 0.99, "lot": 0.99, "returned_units": 0.99, "rejected_units": 0.99},
	}
	got := Validate(e, "Rafiq ne M0052 ke 100 kurte wapas diye")
	if got.Overall > 0.3 {
		t.Fatalf("invented rejected_units must drop Overall <= 0.30, got %.2f (conf=%+v)", got.Overall, got.Confidence)
	}
}

func TestValidate_PreservesIssueReportAndETAUpdate(t *testing.T) {
	for _, intent := range []Intent{IntentIssueReport, IntentETAUpdate} {
		got := Validate(Extraction{
			Intent: intent, LotCode: "M0060",
			Confidence: map[string]float64{"intent": 0.95, "lot": 0.99},
		}, "Bhaiya machine toot gayi on lot M0060")
		if got.Intent != intent || got.Overall < 0.9 {
			t.Fatalf("Validate must preserve %s, got %+v", intent, got)
		}
	}
}

type transientErrExtractor struct{ code int }

func (f transientErrExtractor) Extract(context.Context, string) (Extraction, error) {
	return Extraction{}, &HTTPError{StatusCode: f.code, Body: "rate limited"}
}

func TestChain_PropagateTransientForTemporalRetry(t *testing.T) {
	_, err := Chain{
		Primary: transientErrExtractor{code: 429}, Fallback: RuleExtractor{}, PropagateTransient: true,
	}.Extract(context.Background(), "Rafiq ne M0052 ke 110 kurte wapas diye")
	if err == nil || !IsTransientError(err) {
		t.Fatalf("expected transient 429 propagated to Temporal, got %v", err)
	}

	// Non-retryable 400 still falls back to rules immediately.
	e, err := Chain{
		Primary: transientErrExtractor{code: 400}, Fallback: RuleExtractor{}, PropagateTransient: true,
	}.Extract(context.Background(), "Rafiq ne M0052 ke 110 kurte wapas diye")
	if err != nil || e.Extractor != "rules" || e.ReturnedUnits != 110 {
		t.Fatalf("expected immediate rule fallback on 400, got %+v %v", e, err)
	}
}
