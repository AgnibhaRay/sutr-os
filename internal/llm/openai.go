package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// OpenAICompatible calls any OpenAI-compatible chat endpoint (OpenAI, Gemini's
// /v1beta/openai, Groq, a local vLLM/Ollama) and forces JSON output.
type OpenAICompatible struct {
	BaseURL string // e.g. https://generativelanguage.googleapis.com/v1beta/openai
	APIKey  string
	Model   string
	HTTP    *http.Client
}

const systemPrompt = `You read messages sent to an Indian garment factory (Hinglish, Hindi, English, or OCR text from a challan).
Extract fields. Do NOT do any arithmetic. Do NOT guess numbers that are not written in the message.
Return ONLY a JSON object with these keys:
{
 "intent": "LOT_RETURN" | "VENDOR_BILL" | "DELIVERY_CONFIRMED" | "UNKNOWN",
 "lot_code": string like "M0051" or "",
 "order_code": string like "K1001" or "",
 "karigar_name": string or "",
 "challan_no": string or "",
 "returned_units": number (good pieces or meters returned) or 0,
 "rejected_units": number (pieces/meters marked reject/kharab/defective) or 0,
 "amount_rupees": number or 0,
 "received_by": string or "",
 "confidence": {"intent":0-1,"lot":0-1,"order":0-1,"returned_units":0-1,"rejected_units":0-1,"amount":0-1}
}
LOT_RETURN = a karigar/vendor sent work back. VENDOR_BILL = someone asks to be paid. DELIVERY_CONFIRMED = buyer received goods.`

type llmOut struct {
	Intent        string             `json:"intent"`
	LotCode       string             `json:"lot_code"`
	OrderCode     string             `json:"order_code"`
	KarigarName   string             `json:"karigar_name"`
	ChallanNo     string             `json:"challan_no"`
	ReturnedUnits float64            `json:"returned_units"`
	RejectedUnits float64            `json:"rejected_units"`
	AmountRupees  float64            `json:"amount_rupees"`
	ReceivedBy    string             `json:"received_by"`
	Confidence    map[string]float64 `json:"confidence"`
}

// Extract implements Extractor.
func (o *OpenAICompatible) Extract(ctx context.Context, text string) (Extraction, error) {
	body, _ := json.Marshal(map[string]any{
		"model":           o.Model,
		"temperature":     0,
		"response_format": map[string]string{"type": "json_object"},
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": text},
		},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(o.BaseURL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return Extraction{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+o.APIKey)
	hc := o.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return Extraction{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		return Extraction{}, fmt.Errorf("llm: HTTP %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var chat struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &chat); err != nil || len(chat.Choices) == 0 {
		return Extraction{}, fmt.Errorf("llm: bad response envelope")
	}
	content := strings.TrimSpace(chat.Choices[0].Message.Content)
	content = strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(content, "```json"), "```"), "```")
	var out llmOut
	if err := json.Unmarshal([]byte(content), &out); err != nil {
		return Extraction{}, fmt.Errorf("llm: output is not valid JSON: %w", err)
	}
	return Validate(out.toExtraction("llm:"+o.Model), text), nil
}

func (o llmOut) toExtraction(name string) Extraction {
	e := Extraction{
		Intent: Intent(strings.ToUpper(o.Intent)), LotCode: strings.ToUpper(o.LotCode), OrderCode: strings.ToUpper(o.OrderCode),
		KarigarName: o.KarigarName, ChallanNo: o.ChallanNo, ReturnedUnits: o.ReturnedUnits, RejectedUnits: o.RejectedUnits,
		AmountPaise: int64(math.Round(o.AmountRupees * 100)), ReceivedBy: o.ReceivedBy, Confidence: map[string]float64{}, Extractor: name,
	}
	for k, v := range o.Confidence {
		e.Confidence[k] = math.Max(0, math.Min(1, v))
	}
	return e
}

// Validate is the hallucination guard. A model cannot invent a number: every
// quantity, amount and code it returns must literally appear in the source text,
// otherwise that field's confidence is capped so a human gets asked.
func Validate(e Extraction, source string) Extraction {
	e.Confidence = maps.Clone(e.Confidence) // never mutate the caller's map
	if e.Confidence == nil {
		e.Confidence = map[string]float64{}
	}
	switch e.Intent {
	case IntentLotReturn, IntentVendorBill, IntentDeliveryConfirmed:
	default:
		e.Intent = IntentUnknown
	}
	digits := normalizeDigits(source)
	capIfAbsent := func(field string, present bool) {
		if !present {
			e.Confidence[field] = math.Min(e.Confidence[field], 0.3)
		}
	}
	if e.LotCode != "" {
		capIfAbsent("lot", strings.Contains(strings.ToUpper(source), e.LotCode))
	}
	if e.OrderCode != "" {
		capIfAbsent("order", strings.Contains(strings.ToUpper(source), e.OrderCode))
	}
	if e.ReturnedUnits > 0 {
		capIfAbsent("returned_units", strings.Contains(digits, fmtNum(e.ReturnedUnits)))
	}
	if e.RejectedUnits > 0 {
		capIfAbsent("rejected_units", strings.Contains(digits, fmtNum(e.RejectedUnits)))
	}
	if e.AmountPaise > 0 {
		capIfAbsent("amount", strings.Contains(digits, fmtNum(float64(e.AmountPaise)/100)))
	}
	if e.ReturnedUnits < 0 || e.RejectedUnits < 0 || e.AmountPaise < 0 {
		e.Intent = IntentUnknown
	}
	if e.LotCode == "" && e.KarigarName != "" && e.Confidence["lot"] == 0 {
		e.Confidence["lot"] = 0.7
	}
	e.Finalize()
	return e
}

// Chain tries the primary extractor and falls back on any error.
type Chain struct {
	Primary  Extractor
	Fallback Extractor
}

// Extract implements Extractor.
func (c Chain) Extract(ctx context.Context, text string) (Extraction, error) {
	if c.Primary != nil {
		if e, err := c.Primary.Extract(ctx, text); err == nil {
			return e, nil
		}
	}
	return c.Fallback.Extract(ctx, text)
}

func normalizeDigits(s string) string {
	return strings.NewReplacer(",", "", "₹", " ").Replace(s)
}

func fmtNum(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
