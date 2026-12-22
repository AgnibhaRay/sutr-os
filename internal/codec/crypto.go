// Package codec provides client-side AES-256-GCM Temporal payload encryption
// and payload-size guardrails (Claim-Check readiness) so PII, phone numbers,
// and bank references never sit plaintext inside Temporal Server history.
package codec

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
)

const (
	metadataEncodingEncrypted = "binary/kedon-aes-gcm"
	// MaxPayloadBytes guards against Temporal's hard 2 MB per-payload limit
	// (large challan photos/audio must go to blob storage via Claim-Check).
	MaxPayloadBytes = 1500 * 1024
)

// AESGCMCodec implements Temporal's converter.PayloadCodec using AES-256-GCM.
type AESGCMCodec struct {
	aead cipher.AEAD
}

// NewAESGCMCodec derives a 256-bit key from secret via SHA-256 and returns an
// AEAD payload codec for converter.NewCodecDataConverter.
func NewAESGCMCodec(secret string) (*AESGCMCodec, error) {
	if secret == "" {
		return nil, fmt.Errorf("codec: empty encryption secret")
	}
	key := sha256.Sum256([]byte(secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &AESGCMCodec{aead: aead}, nil
}

// DataConverter returns a Temporal DataConverter wrapping the default converter
// with AES-256-GCM encryption when secret is non-empty, or the default converter.
func DataConverter(secret string) (converter.DataConverter, error) {
	if secret == "" {
		return converter.GetDefaultDataConverter(), nil
	}
	c, err := NewAESGCMCodec(secret)
	if err != nil {
		return nil, err
	}
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), c), nil
}

func (c *AESGCMCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		raw, err := p.Marshal()
		if err != nil {
			return nil, err
		}
		if len(raw) > MaxPayloadBytes {
			return nil, fmt.Errorf("codec: payload size %d exceeds %d byte Claim-Check threshold; offload to blob storage", len(raw), MaxPayloadBytes)
		}
		nonce := make([]byte, c.aead.NonceSize())
		if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
			return nil, err
		}
		ciphertext := c.aead.Seal(nonce, nonce, raw, nil)
		out[i] = &commonpb.Payload{
			Metadata: map[string][]byte{
				converter.MetadataEncoding: []byte(metadataEncodingEncrypted),
			},
			Data: ciphertext,
		}
	}
	return out, nil
}

func (c *AESGCMCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		if string(p.Metadata[converter.MetadataEncoding]) != metadataEncodingEncrypted {
			out[i] = p
			continue
		}
		ns := c.aead.NonceSize()
		if len(p.Data) < ns {
			return nil, fmt.Errorf("codec: truncated encrypted payload")
		}
		plaintext, err := c.aead.Open(nil, p.Data[:ns], p.Data[ns:], nil)
		if err != nil {
			return nil, fmt.Errorf("codec: decrypt payload: %w", err)
		}
		decoded := &commonpb.Payload{}
		if err := decoded.Unmarshal(plaintext); err != nil {
			return nil, err
		}
		out[i] = decoded
	}
	return out, nil
}
