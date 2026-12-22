package codec

import (
	"bytes"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
)

func TestAESGCMCodec_RoundTripAndTamperRejection(t *testing.T) {
	c, err := NewAESGCMCodec("super-secret-factory-key-2026")
	if err != nil {
		t.Fatal(err)
	}
	plain, err := converter.GetDefaultDataConverter().ToPayloads("Maa Tara Dyeing +91-98310-11111 UTR42")
	if err != nil {
		t.Fatal(err)
	}

	enc, err := c.Encode(plain.Payloads)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc) != 1 {
		t.Fatalf("want 1 payload, got %d", len(enc))
	}
	if gotEnc := string(enc[0].Metadata[converter.MetadataEncoding]); gotEnc != metadataEncodingEncrypted {
		t.Fatalf("unexpected encoding header: %q", gotEnc)
	}
	if bytes.Contains(enc[0].Data, []byte("Maa Tara")) || bytes.Contains(enc[0].Data, []byte("98310")) {
		t.Fatal("ciphertext leaked plaintext PII")
	}

	// Valid key decrypts cleanly.
	dec, err := c.Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := converter.GetDefaultDataConverter().FromPayloads(&commonpb.Payloads{Payloads: dec}, &got); err != nil {
		t.Fatal(err)
	}
	if got != "Maa Tara Dyeing +91-98310-11111 UTR42" {
		t.Fatalf("round-trip mismatch: got %q", got)
	}

	// Wrong key must fail authentication.
	wrong, _ := NewAESGCMCodec("wrong-key")
	if _, err := wrong.Decode(enc); err == nil {
		t.Fatal("expected decryption failure with wrong key")
	}

	// Tampered ciphertext must fail GCM tag verification.
	tampered := &commonpb.Payload{
		Metadata: enc[0].Metadata,
		Data:     append([]byte(nil), enc[0].Data...),
	}
	tampered.Data[len(tampered.Data)-1] ^= 0xFF
	if _, err := c.Decode([]*commonpb.Payload{tampered}); err == nil {
		t.Fatal("expected authentication failure on tampered ciphertext")
	}

	// Unencrypted legacy payloads pass through untouched (zero-downtime rollout).
	pass, err := c.Decode(plain.Payloads)
	if err != nil || len(pass) != 1 {
		t.Fatalf("legacy passthrough failed: %v", err)
	}
}

func TestAESGCMCodec_RejectsPayloadOverClaimCheckLimit(t *testing.T) {
	c, err := NewAESGCMCodec("key")
	if err != nil {
		t.Fatal(err)
	}
	huge := &commonpb.Payload{
		Metadata: map[string][]byte{converter.MetadataEncoding: []byte("binary/plain")},
		Data:     bytes.Repeat([]byte("A"), MaxPayloadBytes+1024),
	}
	_, err = c.Encode([]*commonpb.Payload{huge})
	if err == nil || !strings.Contains(err.Error(), "Claim-Check") {
		t.Fatalf("expected Claim-Check rejection, got %v", err)
	}
}

func TestDataConverter_EmptyKeyUsesDefault(t *testing.T) {
	dc, err := DataConverter("")
	if err != nil || dc == nil {
		t.Fatalf("expected default converter, got %v %v", dc, err)
	}
	encDC, err := DataConverter("prod-key")
	if err != nil || encDC == nil {
		t.Fatalf("expected encrypted converter, got %v %v", encDC, err)
	}
	ps, err := encDC.ToPayloads(map[string]any{"order": "K1001", "amount": 45000})
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := encDC.FromPayloads(ps, &out); err != nil {
		t.Fatal(err)
	}
	if out["order"] != "K1001" {
		t.Fatalf("unexpected decoded map: %+v", out)
	}
}
