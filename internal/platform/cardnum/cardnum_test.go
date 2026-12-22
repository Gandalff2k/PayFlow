package cardnum_test

import (
	"testing"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
)

func TestValid(t *testing.T) {
	for pan, want := range map[string]bool{
		"4242424242424242":     true,
		"4000000000009995":     true,
		"4242424242424241":     false,
		"42424242424":          false,
		"42424242424242a2":     false,
		"":                     false,
		"42424242424242424242": false,
	} {
		if got := cardnum.Valid(pan); got != want {
			t.Errorf("Valid(%q) = %v, want %v", pan, got, want)
		}
	}
}

func TestWithCheckDigit(t *testing.T) {
	if got := cardnum.WithCheckDigit("424242424242424"); got != "4242424242424242" {
		t.Fatalf("got %s", got)
	}
	for _, body := range []string{"999999000000001", "999999041234567", "400000000000999"} {
		if pan := cardnum.WithCheckDigit(body); !cardnum.Valid(pan) {
			t.Errorf("%s is not valid", pan)
		}
	}
}

func TestSimulatorPAN(t *testing.T) {
	pan := cardnum.SimulatorPAN("04", 42)
	if len(pan) != 16 || pan[:8] != "99999904" || !cardnum.Valid(pan) {
		t.Fatalf("got %s", pan)
	}
}
