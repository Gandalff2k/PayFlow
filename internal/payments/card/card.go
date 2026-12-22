// Package card is the card as payments holds it for one request: detokenized by vault, sent to
// the bank, never stored.
package card

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
)

// PAN hides itself from every printer: fmt, slog and encoding/json all see ****1234. Only Reveal
// gives the number, and only the bank client calls it.
type PAN string

func (p PAN) Reveal() string { return string(p) }

func (p PAN) String() string {
	if len(p) < 4 {
		return "****"
	}
	return "****" + string(p[len(p)-4:])
}

func (p PAN) GoString() string             { return p.String() }
func (p PAN) LogValue() slog.Value         { return slog.StringValue(p.String()) }
func (p PAN) MarshalJSON() ([]byte, error) { return []byte(strconv.Quote(p.String())), nil }
func (p PAN) MarshalText() ([]byte, error) { return []byte(p.String()), nil }

type Card struct {
	PAN         PAN
	ExpMonth    int
	ExpYear     int
	Last4       string
	Brand       string
	Fingerprint string
}

var (
	ErrNotFound = errors.New("card not found")
	// ErrRejected: vault refused payments' caller key, a configuration error on our side.
	ErrRejected = errors.New("vault rejected the caller key")
	// ErrVaultFailed: vault answered, but with a server error or a body it should not send.
	ErrVaultFailed = errors.New("vault failed")
)

// Resolver is vault's detokenize.
type Resolver interface {
	Detokenize(ctx context.Context, token string) (Card, error)
}
