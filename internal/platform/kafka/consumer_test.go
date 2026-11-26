package kafka

import (
	"testing"
	"time"
)

func TestAttemptsToOutlast(t *testing.T) {
	base := 500 * time.Millisecond
	for _, lease := range []time.Duration{0, time.Second, 15 * time.Second, time.Minute} {
		n := AttemptsToOutlast(lease, base)
		var waited, before time.Duration
		for attempt := 1; attempt < n; attempt++ {
			before = waited
			waited += base << (attempt - 1)
		}
		if waited <= lease || (n > 2 && before > lease) {
			t.Errorf("lease %s: %d attempts wait %s (one fewer waits %s)", lease, n, waited, before)
		}
	}
	if n := AttemptsToOutlast(15*time.Second, base); n != 6 {
		t.Errorf("15s lease with 500ms base: %d attempts, want 6 (0.5+1+2+4+8 = 15.5s)", n)
	}
}
