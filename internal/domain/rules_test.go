package domain

import (
	"testing"
	"time"
)

func TestAssessOrder_AutoAcceptsHealthyOrder(t *testing.T) {
	p := DefaultPolicy()
	now := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	a := AssessOrder(p, 200, 45000, now, now.Add(45*24*time.Hour))

	if a.OrderValuePaise != 90_000_00 {
		t.Fatalf("value = %s, want ₹90,000", Rupees(a.OrderValuePaise))
	}
	// fabric 200×1.6×₹120 = ₹38,400; job-work 320m×₹38 + 200×(₹70+₹45+₹12) = ₹12,160 + ₹25,400
	if want := int64(38_400_00 + 12_160_00 + 25_400_00); a.PlannedCostPaise != want {
		t.Fatalf("cost = %s, want %s", Rupees(a.PlannedCostPaise), Rupees(want))
	}
	if !a.Feasible || !a.AutoAccept || len(a.Reasons) != 0 {
		t.Fatalf("expected auto-accept, got %+v", a)
	}
	if len(a.Plan) != 4 || !a.Plan[1].StartBy.Equal(now.Add(5*24*time.Hour)) {
		t.Fatalf("stitching should start after 5 dyeing days, plan = %+v", a.Plan)
	}
}

func TestAssessOrder_EscalatesBigThinOrLateOrders(t *testing.T) {
	p := DefaultPolicy()
	now := time.Now()
	cases := map[string]Assessment{
		"too big":   AssessOrder(p, 2000, 45000, now, now.Add(60*24*time.Hour)),
		"too thin":  AssessOrder(p, 200, 39000, now, now.Add(60*24*time.Hour)),
		"too tight": AssessOrder(p, 200, 45000, now, now.Add(10*24*time.Hour)),
	}
	for name, a := range cases {
		if a.AutoAccept || len(a.Reasons) == 0 {
			t.Errorf("%s: expected escalation, got %+v", name, a)
		}
	}
}

func TestAssignWork_PrefersQualityAndSplitsByCapacity(t *testing.T) {
	cands := []KarigarCandidate{
		{ID: "bablu", Name: "Bablu", CapacityPerDay: 30, ReworkCount: 9, CompletedLots: 12},
		{ID: "rafiq", Name: "Rafiq", CapacityPerDay: 30, ReworkCount: 0, CompletedLots: 22},
		{ID: "salma", Name: "Salma", CapacityPerDay: 25, ReworkCount: 1, CompletedLots: 18},
	}
	plans, err := AssignWork(cands, 200, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != 2 || plans[0].KarigarID != "rafiq" || plans[1].KarigarID != "salma" {
		t.Fatalf("expected Rafiq then Salma (Bablu skipped for rework), got %+v", plans)
	}
	if plans[0].PiecesIn+plans[1].PiecesIn != 200 {
		t.Fatalf("pieces must add up to 200: %+v", plans)
	}
	if plans[0].PiecesIn != 110 || plans[1].PiecesIn != 90 {
		t.Fatalf("want 110/90 by capacity, got %d/%d", plans[0].PiecesIn, plans[1].PiecesIn)
	}
	if _, err := AssignWork(nil, 10, 1, 1); err != ErrNoKarigar {
		t.Fatalf("want ErrNoKarigar, got %v", err)
	}
}

func TestAssignWork_MetersPerPiece(t *testing.T) {
	plans, _ := AssignWork([]KarigarCandidate{{ID: "d", CapacityPerDay: 400}}, 200, 1.6, 1)
	if plans[0].Units != 320 {
		t.Fatalf("200 kurtas × 1.6 m = 320 m, got %v", plans[0].Units)
	}
}

func TestReconcile_ShortReturnDetector(t *testing.T) {
	tests := []struct {
		name                       string
		issued, returned, rejected float64
		tol                        float64
		wantComplete               bool
		wantShort                  float64
	}{
		{"dye shrinkage inside 3%", 320, 316, 0, 3, true, 0},
		{"fabric never returned", 320, 300, 0, 3, false, 10.4},
		{"everything back with rejects", 90, 88, 2, 0.5, true, 0},
		{"4 kurtas missing", 106, 102, 0, 0.5, false, 3.47},
		{"nothing back yet", 100, 0, 0, 0.5, false, 99.5},
	}
	for _, tc := range tests {
		r := Reconcile(tc.issued, tc.returned, tc.rejected, tc.tol)
		if r.Complete != tc.wantComplete || r.ShortUnits != tc.wantShort {
			t.Errorf("%s: got complete=%v short=%v, want %v/%v (%+v)", tc.name, r.Complete, r.ShortUnits, tc.wantComplete, tc.wantShort, r)
		}
	}
}

func TestPiecesOutAndPayout(t *testing.T) {
	p := DefaultPolicy()
	dye, stitch := p.Stages[0], p.Stages[1]

	r := Reconcile(320, 316, 0, dye.TolerancePct)
	if got := PiecesOut(dye, 200, r); got != 200 {
		t.Errorf("shrinkage inside tolerance must not lose pieces, got %d", got)
	}
	if got := Payout(dye, r); got != 316*3800 {
		t.Errorf("dyer is paid for meters returned: got %s", Rupees(got))
	}
	r = Reconcile(320, 300, 0, dye.TolerancePct) // 10.4 m beyond allowance → 7 kurtas lost
	if got := PiecesOut(dye, 200, r); got != 193 {
		t.Errorf("want 193 pieces after short return, got %d", got)
	}
	r = Reconcile(90, 88, 2, stitch.TolerancePct)
	if got := PiecesOut(stitch, 90, r); got != 88 {
		t.Errorf("rejected pieces drop out: want 88, got %d", got)
	}
	if got := Payout(stitch, r); got != 88*7000 {
		t.Errorf("rejects are not paid: got %s", Rupees(got))
	}
}

func TestRupeesUsesIndianGrouping(t *testing.T) {
	for in, want := range map[int64]string{
		0: "₹0", 12_160_00: "₹12,160", 1_40_000_00: "₹1,40,000", 3_20_00_000_00: "₹3,20,00,000", 3805: "₹38.05", -50_00: "-₹50",
	} {
		if got := Rupees(in); got != want {
			t.Errorf("Rupees(%d) = %s, want %s", in, got, want)
		}
	}
}

func TestPolicyValidate(t *testing.T) {
	if err := DefaultPolicy().Validate(); err != nil {
		t.Fatal(err)
	}
	bad := DefaultPolicy()
	bad.Stages = append(bad.Stages, bad.Stages[0])
	if bad.Validate() == nil {
		t.Fatal("duplicate stage must be rejected")
	}
}
