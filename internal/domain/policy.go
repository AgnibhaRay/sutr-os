// Package domain holds Kedon's factory vocabulary and every deterministic rule
// the agent fleet relies on. Nothing in this package does I/O and nothing here
// is ever decided by an LLM: money, quantities and deadlines are pure Go.
package domain

import (
	"errors"
	"fmt"
	"time"
)

// Unit is how a production stage measures work.
type Unit string

const (
	UnitMeters Unit = "METERS" // fabric stages, e.g. dyeing 320 m of cambric
	UnitPieces Unit = "PIECES" // garment stages, e.g. stitching 100 kurtas
)

// StageSpec is one step of a factory's production pipeline.
// Every factory brings its own list — this is what makes the engine multi-tenant
// without forking code.
type StageSpec struct {
	Name          string  `json:"name"`            // "dyeing"
	Role          string  `json:"role"`            // karigar role that does it: "dyer"
	Unit          Unit    `json:"unit"`            // METERS or PIECES
	UnitsPerPiece float64 `json:"units_per_piece"` // 1.6 m fabric per kurta; 1 for piece stages
	RatePaise     int64   `json:"rate_paise"`      // job-work rate per unit, in paise
	SLADays       int     `json:"sla_days"`        // promised turnaround
	TolerancePct  float64 `json:"tolerance_pct"`   // budgeted loss, e.g. 3% dyeing shrinkage
	MaxLots       int     `json:"max_lots"`        // split work across at most N karigars
}

// Policy is a factory's autonomy blueprint: it decides when agents act alone
// and when they tap the owner on the shoulder.
type Policy struct {
	Stages []StageSpec `json:"stages"`

	FabricMetersPerPiece    float64 `json:"fabric_meters_per_piece"`
	FabricCostPaisePerMeter int64   `json:"fabric_cost_paise_per_meter"`

	AutoAcceptOrderLimitPaise int64   `json:"auto_accept_order_limit_paise"` // bigger orders need the owner
	MinMarginPct              float64 `json:"min_margin_pct"`                // thinner margins need the owner
	AutoPayLimitPaise         int64   `json:"auto_pay_limit_paise"`          // bigger payouts need the owner
	ConfidenceFloor           float64 `json:"confidence_floor"`              // below this, a human confirms what the LLM read
	MaxChases                 int     `json:"max_chases"`                    // reminders before escalating a late lot
	MaxShipShortfallPct       float64 `json:"max_ship_shortfall_pct"`        // ship short without asking up to this
	TransitDays               int     `json:"transit_days"`

	// DaySeconds compresses time for demos. Production = 86400.
	DaySeconds int `json:"day_seconds"`
}

// Day is the length of one "factory day" under this policy.
func (p Policy) Day() time.Duration {
	if p.DaySeconds <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(p.DaySeconds) * time.Second
}

// Days converts factory days into wall-clock duration.
func (p Policy) Days(n int) time.Duration { return time.Duration(n) * p.Day() }

// Validate rejects blueprints the engine cannot run safely.
func (p Policy) Validate() error {
	if len(p.Stages) == 0 {
		return errors.New("policy: at least one stage is required")
	}
	seen := map[string]bool{}
	for i, s := range p.Stages {
		switch {
		case s.Name == "" || s.Role == "":
			return fmt.Errorf("policy: stage %d needs name and role", i)
		case seen[s.Name]:
			return fmt.Errorf("policy: duplicate stage %q", s.Name)
		case s.Unit != UnitMeters && s.Unit != UnitPieces:
			return fmt.Errorf("policy: stage %q has unknown unit %q", s.Name, s.Unit)
		case s.UnitsPerPiece <= 0:
			return fmt.Errorf("policy: stage %q needs units_per_piece > 0", s.Name)
		case s.RatePaise < 0 || s.SLADays <= 0:
			return fmt.Errorf("policy: stage %q needs rate >= 0 and sla_days > 0", s.Name)
		case s.TolerancePct < 0 || s.TolerancePct >= 50:
			return fmt.Errorf("policy: stage %q tolerance must be in [0,50)", s.Name)
		}
		seen[s.Name] = true
	}
	if p.ConfidenceFloor < 0 || p.ConfidenceFloor > 1 {
		return errors.New("policy: confidence_floor must be in [0,1]")
	}
	return nil
}

// DefaultPolicy is a kurta factory in Kolkata. Numbers are illustrative.
func DefaultPolicy() Policy {
	return Policy{
		Stages: []StageSpec{
			{Name: "dyeing", Role: "dyer", Unit: UnitMeters, UnitsPerPiece: 1.6, RatePaise: 3800, SLADays: 5, TolerancePct: 3, MaxLots: 1},
			{Name: "stitching", Role: "tailor", Unit: UnitPieces, UnitsPerPiece: 1, RatePaise: 7000, SLADays: 7, TolerancePct: 0.5, MaxLots: 2},
			{Name: "embroidery", Role: "embroiderer", Unit: UnitPieces, UnitsPerPiece: 1, RatePaise: 4500, SLADays: 6, TolerancePct: 0.5, MaxLots: 2},
			{Name: "finishing", Role: "finisher", Unit: UnitPieces, UnitsPerPiece: 1, RatePaise: 1200, SLADays: 2, TolerancePct: 0, MaxLots: 1},
		},
		FabricMetersPerPiece:      1.6,
		FabricCostPaisePerMeter:   12000,
		AutoAcceptOrderLimitPaise: 2_00_000_00, // ₹2 lakh
		MinMarginPct:              10,
		AutoPayLimitPaise:         25_000_00, // ₹25,000
		ConfidenceFloor:           0.80,
		MaxChases:                 2,
		MaxShipShortfallPct:       3,
		TransitDays:               2,
		DaySeconds:                86400,
	}
}
