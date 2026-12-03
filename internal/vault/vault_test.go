package vault

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
)

func testKey(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }

func TestValidate(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		card  NewCard
		field string
	}{
		"valid":               {NewCard{PAN: "4242424242424242", ExpMonth: 12, ExpYear: 2030}, ""},
		"expires this month":  {NewCard{PAN: "4242424242424242", ExpMonth: 11, ExpYear: 2026}, ""},
		"expired last month":  {NewCard{PAN: "4242424242424242", ExpMonth: 10, ExpYear: 2026}, "exp_year"},
		"bad check digit":     {NewCard{PAN: "4242424242424241", ExpMonth: 12, ExpYear: 2030}, "pan"},
		"month out of range":  {NewCard{PAN: "4242424242424242", ExpMonth: 13, ExpYear: 2030}, "exp_month"},
		"two-digit year":      {NewCard{PAN: "4242424242424242", ExpMonth: 12, ExpYear: 30}, "exp_year"},
		"simulator range pan": {NewCard{PAN: "9999990012345670", ExpMonth: 1, ExpYear: 2031}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			fields := tc.card.validate(now)
			if _, ok := fields[tc.field]; tc.field != "" && !ok || tc.field == "" && len(fields) > 0 {
				t.Fatalf("fields = %v, want %q", fields, tc.field)
			}
			for _, msg := range fields {
				if strings.Contains(msg, tc.card.PAN) {
					t.Fatalf("message %q echoes the PAN", msg)
				}
			}
		})
	}
}

func TestBrand(t *testing.T) {
	for pan, want := range map[string]string{
		"4242424242424242": "visa", "5555555555554444": "mastercard", "2223003122003222": "mastercard",
		"378282246310005": "amex", "9999990012345670": "simulated", "6011111111111117": "unknown",
	} {
		if got := Brand(pan); got != want {
			t.Errorf("Brand(%s) = %s, want %s", pan, got, want)
		}
	}
}

func TestKeyring(t *testing.T) {
	old, err := keyring.Parse("k1:"+testKey(1), "k1")
	if err != nil {
		t.Fatal(err)
	}
	keyID, nonce, ct, err := old.Seal("card_a", []byte("4242424242424242"))
	if err != nil || keyID != "k1" {
		t.Fatalf("seal: %s %v", keyID, err)
	}
	if bytes.Contains(ct, []byte("4242")) {
		t.Fatal("ciphertext contains the plaintext")
	}

	rotated, err := keyring.Parse("k1:"+testKey(1)+",k2:"+testKey(2), "k2")
	if err != nil {
		t.Fatal(err)
	}
	if pan, err := rotated.Open(keyID, "card_a", nonce, ct); err != nil || string(pan) != "4242424242424242" {
		t.Fatalf("old row after rotation: %q %v", pan, err)
	}
	if id, _, _, _ := rotated.Seal("card_b", []byte("x")); id != "k2" {
		t.Fatalf("new rows use %s, want k2", id)
	}
	if _, err := rotated.Open(keyID, "card_b", nonce, ct); err == nil {
		t.Fatal("a ciphertext moved to another token decrypted")
	}
}

func TestKeyringConfig(t *testing.T) {
	for name, tc := range map[string][2]string{
		"active missing": {"k1:" + testKey(1), "k2"},
		"short key":      {"k1:" + base64.StdEncoding.EncodeToString([]byte("short")), "k1"},
		"not base64":     {"k1:***", "k1"},
		"no id":          {testKey(1), "k1"},
	} {
		if _, err := keyring.Parse(tc[0], tc[1]); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestFingerprintIsKeyed(t *testing.T) {
	a, _ := ParseFingerprintKey(testKey(1))
	b, _ := ParseFingerprintKey(testKey(2))
	again, _ := ParseFingerprintKey(testKey(1))
	if a.Of("4242424242424242") != again.Of("4242424242424242") {
		t.Fatal("fingerprint is not stable")
	}
	if a.Of("4242424242424242") == b.Of("4242424242424242") {
		t.Fatal("fingerprint does not depend on the key")
	}
}

func TestCallers(t *testing.T) {
	c, err := ParseCallers("payments:s3cret, ops:other")
	if err != nil {
		t.Fatal(err)
	}
	if name, ok := c.Identify("s3cret"); !ok || name != "payments" {
		t.Fatalf("got %s %v", name, ok)
	}
	for _, s := range []string{"", "s3cre", "s3cret2"} {
		if _, ok := c.Identify(s); ok {
			t.Errorf("%q identified", s)
		}
	}
	if _, err := ParseCallers("payments:"); err == nil {
		t.Fatal("empty secret accepted")
	}
}
