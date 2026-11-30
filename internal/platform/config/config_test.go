package config

import (
	"testing"
	"time"
)

func TestString(t *testing.T) {
	t.Setenv("PF_TEST_STRING", "")
	if got := String("PF_TEST_STRING", "fallback"); got != "fallback" {
		t.Fatalf("empty env: got %q", got)
	}
	t.Setenv("PF_TEST_STRING", "value")
	if got := String("PF_TEST_STRING", "fallback"); got != "value" {
		t.Fatalf("set env: got %q", got)
	}
}

func TestDuration(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{name: "unset uses fallback", value: "", want: 25 * time.Second},
		{name: "valid", value: "300ms", want: 300 * time.Millisecond},
		{name: "garbage", value: "soon", wantErr: true},
		{name: "zero", value: "0s", wantErr: true},
		{name: "negative", value: "-1s", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PF_TEST_DURATION", tt.value)
			got, err := Duration("PF_TEST_DURATION", 25*time.Second)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("want error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInt(t *testing.T) {
	t.Setenv("PF_TEST_INT", "")
	if got, err := Int("PF_TEST_INT", 290); err != nil || got != 290 {
		t.Fatalf("unset: got %d, %v", got, err)
	}
	t.Setenv("PF_TEST_INT", "42")
	if got, err := Int("PF_TEST_INT", 290); err != nil || got != 42 {
		t.Fatalf("set: got %d, %v", got, err)
	}
	t.Setenv("PF_TEST_INT", "4.2")
	if _, err := Int("PF_TEST_INT", 290); err == nil {
		t.Fatal("want error for non-integer")
	}
}

func TestRequired(t *testing.T) {
	t.Setenv("PF_TEST_REQUIRED", "")
	if _, err := Required("PF_TEST_REQUIRED"); err == nil {
		t.Fatal("want error when unset")
	}
	t.Setenv("PF_TEST_REQUIRED", "postgres://x")
	if got, err := Required("PF_TEST_REQUIRED"); err != nil || got != "postgres://x" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestDurations(t *testing.T) {
	t.Setenv("PF_TEST_DURATIONS", "15s, 1m,2h")
	got, err := Durations("PF_TEST_DURATIONS", nil)
	if err != nil || len(got) != 3 || got[1] != time.Minute || got[2] != 2*time.Hour {
		t.Fatalf("got %v, %v", got, err)
	}
	t.Setenv("PF_TEST_DURATIONS", "15s,-1s")
	if _, err := Durations("PF_TEST_DURATIONS", nil); err == nil {
		t.Fatal("want error for a negative delay")
	}
}

func TestSet(t *testing.T) {
	t.Setenv("TEST_SET", " m_a, ,m_b,m_a")
	got := Set("TEST_SET")
	if len(got) != 2 || !got["m_a"] || !got["m_b"] {
		t.Fatalf("got %v", got)
	}
	if len(Set("TEST_SET_MISSING")) != 0 {
		t.Fatal("missing key must be empty")
	}
}
