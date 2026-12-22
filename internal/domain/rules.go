package domain

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// ---------- Sales / Order agent: can we take this order? ----------

// StagePlan is when a stage must start and finish to hit the buyer's date.
type StagePlan struct {
	Stage     string    `json:"stage"`
	StartBy   time.Time `json:"start_by"`
	DueBy     time.Time `json:"due_by"`
	CostPaise int64     `json:"cost_paise"`
}

// Assessment is the Order Agent's go/no-go, computed — never guessed.
type Assessment struct {
	OrderValuePaise  int64       `json:"order_value_paise"`
	FabricCostPaise  int64       `json:"fabric_cost_paise"`
	PlannedCostPaise int64       `json:"planned_cost_paise"`
	MarginPaise      int64       `json:"margin_paise"`
	MarginPct        float64     `json:"margin_pct"`
	DaysNeeded       int         `json:"days_needed"`
	DaysAvailable    int         `json:"days_available"`
	Feasible         bool        `json:"feasible"`
	Plan             []StagePlan `json:"plan"`
	AutoAccept       bool        `json:"auto_accept"`
	Reasons          []string    `json:"reasons"` // why the owner is needed, if at all
}

// AssessOrder prices and schedules an order against a factory's policy.
func AssessOrder(p Policy, qty int, unitPricePaise int64, now, due time.Time) Assessment {
	a := Assessment{OrderValuePaise: int64(qty) * unitPricePaise}
	a.FabricCostPaise = roundPaise(float64(qty) * p.FabricMetersPerPiece * float64(p.FabricCostPaisePerMeter))
	a.PlannedCostPaise = a.FabricCostPaise

	cursor := now
	for _, s := range p.Stages {
		cost := roundPaise(float64(qty) * s.UnitsPerPiece * float64(s.RatePaise))
		a.PlannedCostPaise += cost
		end := cursor.Add(p.Days(s.SLADays))
		a.Plan = append(a.Plan, StagePlan{Stage: s.Name, StartBy: cursor, DueBy: end, CostPaise: cost})
		cursor = end
		a.DaysNeeded += s.SLADays
	}
	a.DaysNeeded += p.TransitDays
	a.DaysAvailable = int(math.Floor(float64(due.Sub(now)) / float64(p.Day())))
	a.Feasible = a.DaysNeeded <= a.DaysAvailable

	a.MarginPaise = a.OrderValuePaise - a.PlannedCostPaise
	if a.OrderValuePaise > 0 {
		a.MarginPct = math.Round(float64(a.MarginPaise)/float64(a.OrderValuePaise)*1000) / 10
	}

	if !a.Feasible {
		a.Reasons = append(a.Reasons, fmt.Sprintf("needs %d days, only %d available", a.DaysNeeded, a.DaysAvailable))
	}
	if a.MarginPct < p.MinMarginPct {
		a.Reasons = append(a.Reasons, fmt.Sprintf("margin %.1f%% is below your %.1f%% floor", a.MarginPct, p.MinMarginPct))
	}
	if a.OrderValuePaise > p.AutoAcceptOrderLimitPaise {
		a.Reasons = append(a.Reasons, fmt.Sprintf("order value %s is above auto-accept limit %s",
			Rupees(a.OrderValuePaise), Rupees(p.AutoAcceptOrderLimitPaise)))
	}
	a.AutoAccept = len(a.Reasons) == 0
	return a
}

// ---------- People agent: who gets the work? ----------

// KarigarCandidate is a worker the People agent can assign.
type KarigarCandidate struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Phone          string `json:"phone"`
	CapacityPerDay int    `json:"capacity_per_day"` // units per day
	ReworkCount    int    `json:"rework_count"`
	CompletedLots  int    `json:"completed_lots"`
	ActiveLots     int    `json:"active_lots"`
}

// LotPlan is the People agent's split before lot codes are allocated.
type LotPlan struct {
	Seq       int     `json:"seq"`
	KarigarID string  `json:"karigar_id"`
	Name      string  `json:"name"`
	Phone     string  `json:"phone"`
	Units     float64 `json:"units"`
	PiecesIn  int     `json:"pieces_in"`
}

// ErrNoKarigar means nobody in the factory can do this stage.
var ErrNoKarigar = errors.New("no karigar available for this stage")

// reworkRate is rejections per completed lot, smoothed so new karigars get a fair start.
func (k KarigarCandidate) reworkRate() float64 {
	return float64(k.ReworkCount) / float64(k.CompletedLots+2)
}

// AssignWork ranks karigars by quality then free capacity and splits pieces
// across the best maxLots of them, in proportion to capacity.
func AssignWork(cands []KarigarCandidate, pieces int, unitsPerPiece float64, maxLots int) ([]LotPlan, error) {
	if len(cands) == 0 {
		return nil, ErrNoKarigar
	}
	if pieces <= 0 {
		return nil, errors.New("pieces must be positive")
	}
	ranked := append([]KarigarCandidate(nil), cands...)
	sort.SliceStable(ranked, func(i, j int) bool {
		ri, rj := ranked[i].reworkRate(), ranked[j].reworkRate()
		if ri != rj {
			return ri < rj
		}
		if ranked[i].ActiveLots != ranked[j].ActiveLots {
			return ranked[i].ActiveLots < ranked[j].ActiveLots
		}
		if ranked[i].CapacityPerDay != ranked[j].CapacityPerDay {
			return ranked[i].CapacityPerDay > ranked[j].CapacityPerDay
		}
		return ranked[i].ID < ranked[j].ID
	})
	if maxLots <= 0 {
		maxLots = 1
	}
	if maxLots > len(ranked) {
		maxLots = len(ranked)
	}
	if maxLots > pieces {
		maxLots = pieces
	}
	chosen := ranked[:maxLots]

	totalCap := 0
	for _, k := range chosen {
		totalCap += max(k.CapacityPerDay, 1)
	}
	plans := make([]LotPlan, len(chosen))
	assigned := 0
	for i, k := range chosen {
		share := pieces * max(k.CapacityPerDay, 1) / totalCap
		plans[i] = LotPlan{Seq: i + 1, KarigarID: k.ID, Name: k.Name, Phone: k.Phone, PiecesIn: share}
		assigned += share
	}
	plans[0].PiecesIn += pieces - assigned // remainder goes to the best-ranked karigar
	out := plans[:0]
	for _, pl := range plans {
		if pl.PiecesIn == 0 {
			continue
		}
		pl.Units = round2(float64(pl.PiecesIn) * unitsPerPiece)
		out = append(out, pl)
	}
	for i := range out {
		out[i].Seq = i + 1
	}
	return out, nil
}

// ---------- Fabric / Work-order agent: did everything come back? ----------

// Reconciliation compares what left the factory with what came back.
type Reconciliation struct {
	Issued     float64 `json:"issued"`
	Returned   float64 `json:"returned"`
	Rejected   float64 `json:"rejected"`
	Missing    float64 `json:"missing"`     // issued - returned - rejected
	Allowed    float64 `json:"allowed"`     // budgeted loss from tolerance
	ShortUnits float64 `json:"short_units"` // missing beyond tolerance: real leakage
	Complete   bool    `json:"complete"`    // everything accounted for within tolerance
}

// Reconcile is the short-return detector. Pure arithmetic over the ledger.
func Reconcile(issued, returned, rejected, tolerancePct float64) Reconciliation {
	r := Reconciliation{Issued: round2(issued), Returned: round2(returned), Rejected: round2(rejected)}
	r.Missing = round2(math.Max(0, issued-returned-rejected))
	r.Allowed = round2(issued * tolerancePct / 100)
	r.ShortUnits = round2(math.Max(0, r.Missing-r.Allowed))
	r.Complete = r.Missing <= r.Allowed
	return r
}

// PiecesOut is how many garments move on to the next stage.
// Meter stages budget shrinkage inside tolerance, so only real shortfall and
// rejected fabric reduce the piece count.
func PiecesOut(s StageSpec, piecesIn int, r Reconciliation) int {
	if s.Unit == UnitMeters {
		lost := math.Ceil((r.ShortUnits + r.Rejected) / s.UnitsPerPiece)
		return max(0, piecesIn-int(lost))
	}
	return max(0, min(piecesIn, int(math.Floor(r.Returned+1e-9))))
}

// Payout is what the karigar earns: good units returned × job-work rate.
// Rejected and missing work is never paid.
func Payout(s StageSpec, r Reconciliation) int64 {
	return roundPaise(r.Returned * float64(s.RatePaise))
}

// UnitValuePaise is what one missing unit costs the factory, for leak reports.
func UnitValuePaise(p Policy, s StageSpec, orderUnitPricePaise int64) int64 {
	if s.Unit == UnitMeters {
		return p.FabricCostPaisePerMeter
	}
	return orderUnitPricePaise
}

// ShipShortfallPct is how far below the ordered quantity a shipment is.
func ShipShortfallPct(ordered, ready int) float64 {
	if ordered <= 0 {
		return 0
	}
	return math.Round(float64(ordered-ready)/float64(ordered)*1000) / 10
}

func round2(f float64) float64   { return math.Round(f*100) / 100 }
func roundPaise(f float64) int64 { return int64(math.Round(f)) }
