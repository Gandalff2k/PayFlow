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
