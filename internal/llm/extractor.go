// Package llm turns unstructured factory chatter — Hinglish WhatsApp text, voice
// transcripts, OCR'd challans — into strict, typed fields with confidence scores.
//
// The contract: the LLM layer EXTRACTS, it never DECIDES. It does no arithmetic,
// moves no money and changes no state. Its output becomes a Temporal signal, and
// deterministic Go code plus the factory's policy decide what happens next.
package llm

import (
	"context"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// Intent is what a message is about.
type Intent string

const (
	IntentLotReturn         Intent = "LOT_RETURN"
	IntentVendorBill        Intent = "VENDOR_BILL"
	IntentDeliveryConfirmed Intent = "DELIVERY_CONFIRMED"
	IntentIssueReport       Intent = "ISSUE_REPORT"
	IntentETAUpdate         Intent = "ETA_UPDATE"
	IntentUnknown           Intent = "UNKNOWN"
)

// TokenUsage records LLM token accounting for per-tenant cost tracking.
type TokenUsage struct {
	PromptTokens     int `json:"prompt_tokens,omitempty"`
	CompletionTokens int `json:"completion_tokens,omitempty"`
	TotalTokens      int `json:"total_tokens,omitempty"`
}

// Extraction is the strict, typed output of reading one message.
type Extraction struct {
	Intent        Intent             `json:"intent"`
	LotCode       string             `json:"lot_code,omitempty"`
	OrderCode     string             `json:"order_code,omitempty"`
	KarigarName   string             `json:"karigar_name,omitempty"`
	ChallanNo     string             `json:"challan_no,omitempty"`
	ReturnedUnits float64            `json:"returned_units,omitempty"`
	RejectedUnits float64            `json:"rejected_units,omitempty"`
	AmountPaise   int64              `json:"amount_paise,omitempty"`
	ReceivedBy    string             `json:"received_by,omitempty"`
	Confidence    map[string]float64 `json:"confidence"`
	Overall       float64            `json:"overall"` // min confidence over fields this intent requires
	Extractor     string             `json:"extractor"`
	Usage         TokenUsage         `json:"usage,omitempty"`
}

// Extractor reads one message.
type Extractor interface {
	Extract(ctx context.Context, text string) (Extraction, error)
}

// Finalize computes Overall from the fields each intent needs.
func (e *Extraction) Finalize() {
	if e.Confidence == nil {
		e.Confidence = map[string]float64{}
	}
	var need []string
	switch e.Intent {
	case IntentLotReturn:
		need = []string{"intent", "lot", "returned_units"}
		if e.RejectedUnits > 0 {
			need = append(need, "rejected_units")
		}
	case IntentVendorBill:
		need = []string{"intent", "lot", "amount"}
	case IntentDeliveryConfirmed:
		need = []string{"intent", "order"}
	case IntentIssueReport, IntentETAUpdate:
		need = []string{"intent"}
	default:
		e.Overall = 0
		return
	}
	overall := 1.0
	for _, f := range need {
		overall = math.Min(overall, e.Confidence[f]) // missing field => 0
	}
	e.Overall = math.Round(overall*100) / 100
}

// ---------------------------------------------------------------------------
// RuleExtractor: deterministic Hinglish parser. Runs offline, costs nothing,
// and is the fallback whenever the hosted model is down or returns junk.
// ---------------------------------------------------------------------------

// RuleExtractor parses common factory phrasing in Hinglish, English and Hindi.
type RuleExtractor struct{}

var (
	reLot     = regexp.MustCompile(`(?i)\b(M\d{4,})\b`)
	reOrder   = regexp.MustCompile(`(?i)\b(K\d{4,})\b`)
	reChallan = regexp.MustCompile(`(?i)(?:challan|chalan|चालान)\s*(?:no\.?|number|#|:)?\s*(\d{2,})`)
	reAmount  = regexp.MustCompile(`(?i)(?:₹|rs\.?|inr|rupees?)\s*([\d,]+(?:\.\d{1,2})?)`)
	reQtyUnit = regexp.MustCompile(`(?i)\b(\d+(?:\.\d+)?)\s*(m|mtr|mtrs|meter|meters|metre|metres|मीटर|kurt[aie]s?|kurtis?|pcs|pc|piece|pieces|shirts?|nag|पीस|कुर्ते)\b`)
	reReject  = regexp.MustCompile(`(?i)\b(\d+(?:\.\d+)?)\s*(?:m|mtr|pcs|pc|piece|pieces|kurt[aie]s?|nag)?\s*(?:reject(?:ed)?|kharab|defect(?:ive)?|damage(?:d)?|faulty|ganda|खराब)`)
	reName    = regexp.MustCompile(`\b([A-Z][a-z]+(?:\s[A-Z][a-z]+)?)\s+(?:ne|ka|ki|ke|se|bhai|ji)\b`)
	reBareNum = regexp.MustCompile(`\b(\d+(?:\.\d+)?)\b`)
)

var (
	billWords     = []string{"bill", "invoice", "payment", "bhugtan", "paisa", "paise do", "dues", "बिल"}
	deliveryWords = []string{"deliver", "received", "receive", "mil gaya", "mil gaye", "pahunch", "reached", "पहुंच"}
	returnWords   = []string{"wapas", "vapas", "return", "diye", "de diya", "de diye", "bhej diya", "bhej diye", "bheja", "aaya", "aa gaya", "aa gaye", "jama", "वापस", "दिए", "भेज दिया"}
	issueWords    = []string{"machine kharab", "machine toot", "toot gayi", "broken", "sick", "bimar", "nahi ho payega", "nahi ho raha", "nahi ban raha", "ruk gaya", "stuck", "shift kar", "kisi aur ko", "power cut", "problem"}
	etaWords      = []string{"kal shaam", "kal tak", "parso", "eta", "late hoga", "de paunga", "bhej dunga"}
)

// Extract implements Extractor.
func (RuleExtractor) Extract(_ context.Context, text string) (Extraction, error) {
	e := Extraction{Intent: IntentUnknown, Confidence: map[string]float64{}, Extractor: "rules"}
	low := strings.ToLower(text)

	if m := reLot.FindStringSubmatch(text); m != nil {
		e.LotCode, e.Confidence["lot"] = strings.ToUpper(m[1]), 0.99
	}
	if m := reOrder.FindStringSubmatch(text); m != nil {
		e.OrderCode, e.Confidence["order"] = strings.ToUpper(m[1]), 0.99
	}
	if m := reChallan.FindStringSubmatch(text); m != nil {
		e.ChallanNo, e.Confidence["challan"] = m[1], 0.95
	}
	if m := reName.FindStringSubmatch(text); m != nil {
		e.KarigarName, e.Confidence["karigar"] = m[1], 0.75
		if e.LotCode == "" {
			e.Confidence["lot"] = 0.7 // lot will be inferred from karigar's open lots
		}
	}
	if m := reAmount.FindStringSubmatch(text); m != nil {
		if v, err := strconv.ParseFloat(strings.ReplaceAll(m[1], ",", ""), 64); err == nil {
			e.AmountPaise, e.Confidence["amount"] = int64(math.Round(v*100)), 0.95
		}
	}

	switch {
	case containsAny(low, billWords) && e.AmountPaise > 0:
		e.Intent, e.Confidence["intent"] = IntentVendorBill, 0.9
	case containsAny(low, deliveryWords) && e.LotCode == "":
		e.Intent, e.Confidence["intent"] = IntentDeliveryConfirmed, 0.9
		e.ReceivedBy = e.KarigarName
	case containsAny(low, returnWords):
		e.Intent, e.Confidence["intent"] = IntentLotReturn, 0.9
		e.extractQuantities(text)
	case containsAny(low, issueWords):
		e.Intent, e.Confidence["intent"] = IntentIssueReport, 0.88
	case containsAny(low, etaWords):
		e.Intent, e.Confidence["intent"] = IntentETAUpdate, 0.85
	}
	e.Finalize()
	return e, nil
}

func (e *Extraction) extractQuantities(text string) {
	rejectSpans := reReject.FindAllStringSubmatchIndex(text, -1)
	for _, s := range rejectSpans {
		v, _ := strconv.ParseFloat(text[s[2]:s[3]], 64)
		e.RejectedUnits += v
		e.Confidence["rejected_units"] = 0.85
	}
	inReject := func(i int) bool {
		for _, s := range rejectSpans {
			if i >= s[0] && i < s[1] {
				return true
			}
		}
		return false
	}
	for _, s := range reQtyUnit.FindAllStringSubmatchIndex(text, -1) {
		if inReject(s[0]) {
			continue
		}
		v, _ := strconv.ParseFloat(text[s[2]:s[3]], 64)
		e.ReturnedUnits, e.Confidence["returned_units"] = v, 0.92
		return
	}
	// No unit word: fall back to a bare number that isn't a code, challan or reject count.
	for _, s := range reBareNum.FindAllStringSubmatchIndex(text, -1) {
		tok := text[s[2]:s[3]]
		if inReject(s[0]) || tok == e.ChallanNo || strings.Contains(e.LotCode+e.OrderCode, tok) {
			continue
		}
		v, _ := strconv.ParseFloat(tok, 64)
		e.ReturnedUnits, e.Confidence["returned_units"] = v, 0.55 // a guess: the owner will be asked
		return
	}
}

func containsAny(s string, words []string) bool {
	for _, w := range words {
		if strings.Contains(s, w) {
			return true
		}
	}
	return false
}
