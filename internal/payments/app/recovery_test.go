package app

import (
	"testing"
	"time"
)

func TestRetryBackoff(t *testing.T) {
	for retries, want := range map[int]time.Duration{0: time.Second, 1: 2 * time.Second, 5: 32 * time.Second, 6: time.Minute, 100: time.Minute} {
		if got := retryBackoff(retries); got != want {
			t.Errorf("retry %d: %s, want %s", retries, got, want)
		}
	}
}
