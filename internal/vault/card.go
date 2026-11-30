// Package vault keeps card numbers encrypted and hands them out by token to known callers only.
package vault

import (
	"crypto/rand"
	"encoding/base32"
	"fmt"
	"strings"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
)

type NewCard struct {
	PAN      string `json:"pan"`
	ExpMonth int    `json:"exp_month"`
	ExpYear  int    `json:"exp_year"`
}

type CardInfo struct {
	Token    string `json:"token"`
	Last4    string `json:"last4"`
	Brand    string `json:"brand"`
	ExpMonth int    `json:"exp_month"`
	ExpYear  int    `json:"exp_year"`
}

type Detokenized struct {
	PAN         string `json:"pan"`
	ExpMonth    int    `json:"exp_month"`
	ExpYear     int    `json:"exp_year"`
	Last4       string `json:"last4"`
	Brand       string `json:"brand"`
	Fingerprint string `json:"fingerprint"`
}

// validate never puts the PAN into a message: the fields go back to the caller and into logs.
func (c NewCard) validate(now time.Time) map[string]string {
	fields := map[string]string{}
	if !cardnum.Valid(c.PAN) {
		fields["pan"] = "12 to 19 digits with a valid check digit"
	}
	switch {
	case c.ExpMonth < 1 || c.ExpMonth > 12:
		fields["exp_month"] = "1 to 12"
	case c.ExpYear < 1000 || c.ExpYear > 9999:
		fields["exp_year"] = "four digits"
	case !time.Date(c.ExpYear, time.Month(c.ExpMonth)+1, 1, 0, 0, 0, 0, time.UTC).After(now):
		fields["exp_year"] = "the card has expired"
	}
	return fields
}

func Brand(pan string) string {
	switch {
	case strings.HasPrefix(pan, cardnum.SimulatorPrefix):
		return "simulated"
	case strings.HasPrefix(pan, "4"):
		return "visa"
	case strings.HasPrefix(pan, "34"), strings.HasPrefix(pan, "37"):
		return "amex"
	case len(pan) >= 4 && (pan[:2] >= "51" && pan[:2] <= "55" || pan[:4] >= "2221" && pan[:4] <= "2720"):
		return "mastercard"
	}
	return "unknown"
}

var tokenEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

func newToken() (string, error) {
	b := make([]byte, 15)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("token: %w", err)
	}
	return "card_" + tokenEncoding.EncodeToString(b), nil
}
