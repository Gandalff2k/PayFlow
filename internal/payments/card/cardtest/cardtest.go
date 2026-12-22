// Package cardtest is a vault stand-in for payments' tests: tokens name the card they stand for.
package cardtest

import (
	"context"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
)

// MissingToken is the token the fake vault does not know.
const MissingToken = "card_missing"

var named = map[string]string{
	"tok_ok":                 "4242424242424242",
	"tok_insufficient_funds": "4000000000009995",
	"tok_do_not_honor":       "4000000000000002",
	"tok_stolen":             "4000000000009979",
	"tok_slow":               cardnum.SimulatorPAN("04", 0),
	// The issuer approves it only with a passed 3DS challenge.
	"tok_sca": cardnum.SimulatorPAN("10", 0),
}

// PANFor maps a token to the card bank-sim will see. Tokens without a fixed card get their own
// approving simulator card, which a test can script on bank-sim by the same PAN.
func PANFor(token string) string {
	if pan, ok := named[token]; ok {
		return pan
	}
	return cardnum.SimulatorPAN("00", int(fnv32(token)%10_000_000))
}

func fnv32(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// Vault resolves every token through PANFor except MissingToken, and counts its calls.
type Vault struct {
	mu    sync.Mutex
	calls int
	// Fail, when set, answers every call instead.
	Fail func(ctx context.Context) error
}

func (v *Vault) Detokenize(ctx context.Context, token string) (card.Card, error) {
	v.mu.Lock()
	v.calls++
	fail := v.Fail
	v.mu.Unlock()
	if fail != nil {
		if err := fail(ctx); err != nil {
			return card.Card{}, err
		}
	}
	if token == MissingToken {
		return card.Card{}, card.ErrNotFound
	}
	pan := PANFor(token)
	brand := "visa"
	if strings.HasPrefix(pan, cardnum.SimulatorPrefix) {
		brand = "simulated"
	}
	return card.Card{
		PAN: card.PAN(pan), ExpMonth: 12, ExpYear: 2030, Last4: pan[len(pan)-4:], Brand: brand,
		Fingerprint: fmt.Sprintf("fp_%08x", fnv32(pan)),
	}, nil
}

func (v *Vault) Calls() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls
}
