package webhooksig

import (
	"errors"
	"testing"
	"time"
)

func TestSignVerify(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"id":"e1","type":"subscription.renewed"}`)
	header := Sign("whsec_1", now, body)

	if err := Verify("whsec_1", header, body, now.Add(time.Minute), 5*time.Minute); err != nil {
		t.Fatalf("valid: %v", err)
	}
	if err := Verify("whsec_1", header, []byte(`{"id":"e1","type":"subscription.canceled"}`), now, 5*time.Minute); !errors.Is(err, ErrMismatch) {
		t.Fatalf("tampered body: %v", err)
	}
	if err := Verify("whsec_2", header, body, now, 5*time.Minute); !errors.Is(err, ErrMismatch) {
		t.Fatalf("wrong secret: %v", err)
	}
	if err := Verify("whsec_1", header, body, now.Add(6*time.Minute), 5*time.Minute); !errors.Is(err, ErrTooOld) {
		t.Fatalf("replayed later: %v", err)
	}
	for _, bad := range []string{"", "t=abc,v1=00", "t=1", "t=1,v1=zz"} {
		if err := Verify("whsec_1", bad, body, now, 5*time.Minute); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%q: %v", bad, err)
		}
	}
}
