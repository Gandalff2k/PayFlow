package app

import "testing"

func TestParseFees(t *testing.T) {
	fees, err := ParseFees(DefaultFees)
	if err != nil || len(fees) != 6 {
		t.Fatalf("default fees: %v %v", fees, err)
	}
	for _, bad := range []string{"USD:1500", DefaultFees + ",XXX:1", DefaultFees + ",USD:-1", "USD"} {
		if _, err := ParseFees(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}
