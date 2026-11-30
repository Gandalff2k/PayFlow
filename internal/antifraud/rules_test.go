package antifraud

import (
	"slices"
	"testing"
	"time"
)

func TestEvaluate(t *testing.T) {
	limits := Limits{Window: 10 * time.Minute, DeviceCards: 3, IPCards: 5}
	cases := []struct {
		name  string
		facts Facts
		want  Decision
		rules []string
	}{
		{"clean", Facts{DeviceCards: 1, IPCards: 1}, Approve, nil},
		{"device at the limit", Facts{DeviceCards: 3, IPCards: 3}, Approve, nil},
		{"4th card on a device", Facts{DeviceCards: 4, IPCards: 4}, Decline, []string{RuleDeviceCardVelocity}},
		{"6th card on an ip", Facts{DeviceCards: 1, IPCards: 6}, Decline, []string{RuleIPCardVelocity}},
		{"no signals", Facts{}, Approve, nil},
		{"everything", Facts{Blocklisted: true, DeviceCards: 9, IPCards: 9}, Decline,
			[]string{RuleBlocklist, RuleDeviceCardVelocity, RuleIPCardVelocity}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, rules := Evaluate(c.facts, limits)
			if got != c.want || !slices.Equal(rules, c.rules) {
				t.Fatalf("got %s %v, want %s %v", got, rules, c.want, c.rules)
			}
		})
	}
}
