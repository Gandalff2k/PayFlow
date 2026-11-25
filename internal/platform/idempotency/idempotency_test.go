package idempotency

import (
	"bytes"
	"encoding/json"
	"testing"
)

type chargeBody struct {
	Amount struct {
		Minor    int64  `json:"minor"`
		Currency string `json:"currency"`
	} `json:"amount"`
	CardToken string `json:"card_token"`
}

func hashOf(t *testing.T, path, raw string) []byte {
	t.Helper()
	var body chargeBody
	if err := json.Unmarshal([]byte(raw), &body); err != nil {
		t.Fatal(err)
	}
	h, err := Hash("POST", path, body)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestHashIgnoresKeyOrderAndWhitespace(t *testing.T) {
	a := hashOf(t, "/v1/payments", `{"amount":{"minor":1099,"currency":"USD"},"card_token":"tok_ok"}`)
	b := hashOf(t, "/v1/payments", `{ "card_token": "tok_ok",
		"amount": { "currency": "USD", "minor": 1099 } }`)
	if !bytes.Equal(a, b) {
		t.Fatal("reordered keys gave a different hash")
	}
}

func TestHashSeesBodyAndPath(t *testing.T) {
	base := hashOf(t, "/v1/payments", `{"amount":{"minor":1099,"currency":"USD"},"card_token":"tok_ok"}`)
	for name, other := range map[string][]byte{
		"amount": hashOf(t, "/v1/payments", `{"amount":{"minor":1100,"currency":"USD"},"card_token":"tok_ok"}`),
		"path":   hashOf(t, "/v1/payments/x/refunds", `{"amount":{"minor":1099,"currency":"USD"},"card_token":"tok_ok"}`),
	} {
		if bytes.Equal(base, other) {
			t.Errorf("different %s gave the same hash", name)
		}
	}
}
