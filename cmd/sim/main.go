// Command sim plays the outside world — karigars, a dye house, a buyer — by
// sending WhatsApp-style Hinglish messages to Kedon's public inbox API. It
// never touches the database or Temporal: it is a pure black-box test of the
// fleet, and it misbehaves the way real factories do.
//
//	Maa Tara Dyeing  returns fabric with normal shrinkage, then sends a duplicate bill
//	Rafiq            returns everything on time
//	Salma            returns with 2 rejects ("2 kharab")
//	Imran            returns short ("baaki baad mein") and never sends the rest
//	Nasreen          sends a vague message ("92 ke aas paas") the parser isn't sure about
//	Sunita           returns everything
//	Buyer            confirms delivery after transit
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"strings"
	"time"
)

type lot struct {
	ID        string    `json:"id"`
	Code      string    `json:"lot_code"`
	Stage     string    `json:"stage"`
	Karigar   string    `json:"karigar"`
	Unit      string    `json:"unit"`
	Issued    float64   `json:"issued"`
	Returned  float64   `json:"returned"`
	Rejected  float64   `json:"rejected"`
	Status    string    `json:"status"`
	SLADueAt  time.Time `json:"sla_due_at"`
	PaidPaise int64     `json:"paid_paise"`
}

type order struct {
	ID        string `json:"id"`
	Code      string `json:"order_code"`
	BuyerName string `json:"buyer_name"`
	Status    string `json:"status"`
	Quantity  int    `json:"quantity"`
	Lots      []lot  `json:"lots"`
}

type dashboard struct {
	Tenant struct {
		Policy struct {
			DaySeconds int `json:"day_seconds"`
		} `json:"policy"`
	} `json:"tenant"`
	Orders []order `json:"orders"`
}

var (
	apiURL = flag.String("api", "http://127.0.0.1:8080", "Kedon API base URL")
	tenant = flag.String("tenant", "11111111-1111-1111-1111-111111111111", "tenant ID")
	place  = flag.Bool("order", false, "place a demo order (200 kurtas for Sohan Exports) on start")
	speed  = flag.Float64("reply-at", 0.55, "karigars reply at this fraction of the SLA")
)

func main() {
	flag.Parse()
	if *place {
		post("/orders", map[string]any{"buyer_name": "Sohan Exports", "buyer_phone": "+91-98310-55555", "item_name": "kurtas",
			"quantity": 200, "unit_price_rupees": 450, "due_in_days": 30})
	}
	firstSeen := map[string]time.Time{}
	sent := map[string]bool{}
	log.Printf("simulator running against %s — playing karigars and buyers", *apiURL)
	for range time.Tick(time.Second) {
		var d dashboard
		if err := get("/dashboard", &d); err != nil {
			log.Printf("dashboard: %v", err)
			continue
		}
		day := time.Duration(max(d.Tenant.Policy.DaySeconds, 1)) * time.Second
		for _, o := range d.Orders {
			for _, l := range o.Lots {
				if _, ok := firstSeen[l.ID]; !ok {
					firstSeen[l.ID] = time.Now()
				}
				act(o, l, firstSeen[l.ID], day, sent)
			}
			if o.Status == "DISPATCHED" {
				key := "deliver-" + o.ID
				if _, ok := firstSeen[key]; !ok {
					firstSeen[key] = time.Now()
				}
				if time.Since(firstSeen[key]) > day && !sent[key] {
					sent[key] = true
					say(key, o.BuyerName, fmt.Sprintf("%s ka maal mil gaya, sab theek hai. — %s", o.Code, o.BuyerName))
				}
			}
		}
	}
}

func act(o order, l lot, seen time.Time, day time.Duration, sent map[string]bool) {
	first := strings.Fields(l.Karigar)[0]
	open := l.Status == "ISSUED" || l.Status == "LATE"
	left := l.Issued - l.Returned - l.Rejected
	replyAfter := time.Duration(float64(l.SLADueAt.Sub(seen)) * *speed)
	due := time.Since(seen) >= replyAfter

	// The dye house tries to get paid twice, a little after the real payout.
	if first == "Maa" && l.PaidPaise > 0 && !sent["bill-"+l.ID] {
		sent["bill-"+l.ID] = true
		go func() {
			time.Sleep(day / 2)
			say("bill-"+l.Code, l.Karigar, fmt.Sprintf("Maa Tara Dyeing ka bill: lot %s dyeing, challan 2241, ₹12,160 payment kar dijiye", l.Code))
		}()
	}
	if !open || !due || sent["ret-"+l.ID] || left <= 0 {
		return
	}
	sent["ret-"+l.ID] = true
	n := int(math.Round(left))
	var text string
	switch first {
	case "Maa":
		m := math.Round(l.Issued*0.9875*100) / 100 // 1.25% shrinkage: inside the 3% allowance
		text = fmt.Sprintf("Maa Tara Dyeing: lot %s ka %.2f m kapda dye hoke wapas bhej diya, challan 2241", l.Code, m)
	case "Salma":
		text = fmt.Sprintf("Salma ne %s ke %d kurte wapas diye, 2 kharab", l.Code, n-2)
	case "Imran":
		text = fmt.Sprintf("Imran ne %s ke %d kurte wapas diye, baaki baad mein", l.Code, n-4)
	case "Nasreen":
		text = fmt.Sprintf("Nasreen: %s wapas bhej diya, %d ke aas paas", l.Code, n)
	default:
		text = fmt.Sprintf("%s ne %s ke %d kurte wapas diye", first, l.Code, n)
	}
	say("ret-"+l.Code, l.Karigar, text)
}

// say posts to the inbox. Message IDs are deterministic, so restarting the
// simulator re-sends nothing new: Kedon dedupes on external_id.
func say(id, sender, text string) {
	log.Printf("📱 %s: %s", sender, text)
	post("/inbox", map[string]string{"external_id": "sim-" + id, "sender": sender, "text": text})
}

func post(path string, body any) {
	b, _ := json.Marshal(body)
	resp, err := http.Post(*apiURL+"/v1/tenants/"+*tenant+path, "application/json", bytes.NewReader(b))
	if err != nil {
		log.Printf("POST %s: %v", path, err)
		return
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode >= 300 {
		log.Printf("POST %s → %d %v", path, resp.StatusCode, out)
	} else if code, ok := out["order_code"]; ok {
		log.Printf("🧾 placed order %v", code)
	}
}

func get(path string, out any) error {
	resp, err := http.Get(*apiURL + "/v1/tenants/" + *tenant + path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
