// Package bank is the payout boundary. The only guarantee the fleet relies on is
// the one every serious payout API gives (RazorpayX's X-Payout-Idempotency,
// Stripe's Idempotency-Key): the same key never moves money twice.
package bank

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TransferRequest is a payout instruction.
type TransferRequest struct {
	IdempotencyKey string
	Beneficiary    string
	AmountPaise    int64
	Narration      string
}

// TransferResult is the bank's receipt.
type TransferResult struct {
	BankRef  string `json:"bank_ref"`
	Replayed bool   `json:"replayed"` // true = bank recognised the key and did NOT move money again
}

// Gateway moves money.
type Gateway interface {
	Transfer(ctx context.Context, req TransferRequest) (TransferResult, error)
}

// ErrKeyReuse mirrors real gateways: same key with different parameters is a bug, not a retry.
var ErrKeyReuse = errors.New("bank: idempotency key reused with different amount or beneficiary")

// MockGateway simulates a payout API on its own Postgres schema so it survives
// worker crashes exactly like a real bank would.
type MockGateway struct {
	Pool *pgxpool.Pool
}

// Transfer is idempotent on req.IdempotencyKey.
func (g *MockGateway) Transfer(ctx context.Context, req TransferRequest) (TransferResult, error) {
	if req.IdempotencyKey == "" || req.AmountPaise <= 0 {
		return TransferResult{}, fmt.Errorf("bank: invalid transfer request")
	}
	var ref string
	err := g.Pool.QueryRow(ctx, `INSERT INTO mockbank.transfers (idempotency_key, beneficiary, amount_paise, narration)
		VALUES ($1, $2, $3, $4) ON CONFLICT (idempotency_key) DO NOTHING RETURNING bank_ref`,
		req.IdempotencyKey, req.Beneficiary, req.AmountPaise, req.Narration).Scan(&ref)
	if err == nil {
		return TransferResult{BankRef: ref}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return TransferResult{}, err
	}
	var amount int64
	var beneficiary string
	if err := g.Pool.QueryRow(ctx, `SELECT bank_ref, amount_paise, beneficiary FROM mockbank.transfers
		WHERE idempotency_key = $1`, req.IdempotencyKey).Scan(&ref, &amount, &beneficiary); err != nil {
		return TransferResult{}, err
	}
	if amount != req.AmountPaise || beneficiary != req.Beneficiary {
		return TransferResult{}, ErrKeyReuse
	}
	return TransferResult{BankRef: ref, Replayed: true}, nil
}
