package domain

import (
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Strategy string

const (
	StrategyFixed Strategy = "fixed"
	StrategySmart Strategy = "smart"
)

// StrategyMode is the setting: one strategy for every new subscription, or "ab", half and half.
type StrategyMode string

const StrategyAB StrategyMode = "ab"

func ParseStrategyMode(s string) (StrategyMode, error) {
	switch m := StrategyMode(s); m {
	case StrategyMode(StrategyFixed), StrategyMode(StrategySmart), StrategyAB:
		return m, nil
	default:
		return "", fmt.Errorf("retry strategy %q: want fixed, smart or ab", s)
	}
}

// Assign picks a new subscription's strategy. Under ab the id decides, so a subscription always
// lands in the same group whatever order subscriptions arrive in.
func (m StrategyMode) Assign(id uuid.UUID) Strategy {
	if m != StrategyAB {
		return Strategy(m)
	}
	h := fnv.New32a()
	_, _ = h.Write(id[:])
	if h.Sum32()%2 == 0 {
		return StrategyFixed
	}
	return StrategySmart
}

// Paydays is the calendar the smart strategy assumes its customers are paid on.
type Paydays interface {
	Next(after time.Time) time.Time
}

// MonthDays: paid at midnight UTC on these days of each month (clamped to short months).
type MonthDays []int

func (d MonthDays) Next(after time.Time) time.Time {
	a := after.UTC()
	for m := 0; m < 2; m++ {
		first := time.Date(a.Year(), a.Month(), 1, 0, 0, 0, 0, time.UTC).AddDate(0, m, 0)
		last := daysIn(first.Year(), first.Month())
		for _, day := range d {
			t := first.AddDate(0, 0, min(day, last)-1)
			if t.After(a) {
				return t
			}
		}
	}
	return after // unreachable with at least one day
}

// Every: paid every period from the Unix epoch (the simulator's compressed calendar).
type Every time.Duration

func (e Every) Next(after time.Time) time.Time {
	p := int64(e)
	n := after.UnixNano()/p + 1
	if after.UnixNano() < 0 && after.UnixNano()%p != 0 {
		n--
	}
	return time.Unix(0, n*p)
}

// ParsePaydays reads "month_days:1,15" or "every:60s".
func ParsePaydays(s string) (Paydays, error) {
	kind, arg, _ := strings.Cut(s, ":")
	switch kind {
	case "month_days":
		var days MonthDays
		for part := range strings.SplitSeq(arg, ",") {
			d, err := strconv.Atoi(strings.TrimSpace(part))
			if err != nil || d < 1 || d > 31 {
				return nil, fmt.Errorf("paydays %q: day %q", s, part)
			}
			days = append(days, d)
		}
		slices.Sort(days)
		return days, nil
	case "every":
		d, err := parseDuration(arg)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("paydays %q: want every:<positive duration>", s)
		}
		return Every(d), nil
	default:
		return nil, fmt.Errorf("paydays %q: want month_days:1,15 or every:<duration>", s)
	}
}

type RetryRule struct {
	AfterPayday bool
	Offset      time.Duration
}

// SmartRule: a rule per decline code, and Default for every other soft code.
type SmartRule struct {
	Codes   map[string]RetryRule
	Default RetryRule
}

func (r SmartRule) For(code string) RetryRule {
	if rule, ok := r.Codes[code]; ok {
		return rule
	}
	return r.Default
}

// ParseSmartRule reads "insufficient_funds=payday+1d;*=1d". "*" is required and cannot wait for
// a payday: it is the fallback when the payday is too late.
func ParseSmartRule(s string) (SmartRule, error) {
	out := SmartRule{Codes: map[string]RetryRule{}}
	hasDefault := false
	for item := range strings.SplitSeq(s, ";") {
		code, spec, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok || code == "" {
			return SmartRule{}, fmt.Errorf("smart retry %q: want code=delay or code=payday+delay", item)
		}
		var rule RetryRule
		if rest, found := strings.CutPrefix(spec, "payday"); found {
			rule.AfterPayday = true
			spec = strings.TrimPrefix(rest, "+")
			if spec == "" {
				spec = "0s"
			}
		}
		d, err := parseDuration(spec)
		if err != nil || d < 0 {
			return SmartRule{}, fmt.Errorf("smart retry %q: delay %q", item, spec)
		}
		rule.Offset = d
		if code == "*" {
			if rule.AfterPayday {
				return SmartRule{}, errors.New(`smart retry: "*" cannot wait for a payday`)
			}
			out.Default, hasDefault = rule, true
			continue
		}
		out.Codes[code] = rule
	}
	if !hasDefault {
		return SmartRule{}, errors.New(`smart retry: "*" is required`)
	}
	return out, nil
}

// parseDuration is time.ParseDuration plus whole days ("1d").
func parseDuration(s string) (time.Duration, error) {
	if days, ok := strings.CutSuffix(s, "d"); ok {
		n, err := strconv.Atoi(days)
		if err != nil {
			return 0, fmt.Errorf("duration %q: %w", s, err)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("duration %q: %w", s, err)
	}
	return d, nil
}

// Retries decides when a declined renewal is tried again. Both strategies get as many retries
// per period as Fixed has delays: they differ in when they retry, not in how often.
type Retries struct {
	Fixed   RetryPolicy
	Smart   SmartRule
	Paydays Paydays
}

// RetryAt is when attempt r.Attempt+1 of the period runs, or false when the period has no retries
// left. A payday after the period ends is too late to help it, so the smart strategy falls back
// to its default delay.
func (p Retries) RetryAt(sub Subscription, r Renewal, code string, declinedAt time.Time) (time.Time, bool) {
	delay, ok := p.Fixed.DelayAfter(r.Attempt)
	if !ok {
		return time.Time{}, false
	}
	if sub.RetryStrategy != StrategySmart {
		return declinedAt.Add(delay), true
	}
	rule := p.Smart.For(code)
	if rule.AfterPayday && p.Paydays != nil {
		at := p.Paydays.Next(declinedAt).Add(rule.Offset)
		if _, end := sub.Period(r.Period); at.Before(end) {
			return at, true
		}
		rule = p.Smart.Default
	}
	return declinedAt.Add(rule.Offset), true
}
