package antifraud

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Decision string

const (
	Approve   Decision = "approve"
	Decline   Decision = "decline"
	Challenge Decision = "challenge"
)

// 3DS policy per merchant: challenge every customer-initiated payment no rule declined, only those
// whose score is in the challenge band, or none.
const (
	ThreeDSAlways = "always"
	ThreeDSRisk   = "risk"
	ThreeDSNever  = "never"
)

// ParseThreeDSPolicy reads "m_shop_3ds=always;m_shop_risk=risk".
func ParseThreeDSPolicy(spec string) (map[string]string, error) {
	out := map[string]string{}
	for item := range strings.SplitSeq(spec, ";") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		merchant, policy, ok := strings.Cut(item, "=")
		if !ok || merchant == "" || (policy != ThreeDSAlways && policy != ThreeDSRisk && policy != ThreeDSNever) {
			return nil, fmt.Errorf("3DS policy %q: want merchant=always, risk or never", item)
		}
		out[merchant] = policy
	}
	return out, nil
}

// The original hard-coded rules, seeded as version 1 of rules as data.
const (
	RuleBlocklist          = "blocklist"
	RuleDeviceCardVelocity = "device_card_velocity"
	RuleIPCardVelocity     = "ip_card_velocity"
	RuleLinkToBlocked      = "link_to_blocked"
)

const (
	KindList     = "list"
	KindVelocity = "velocity"
	KindAmount   = "amount"
	KindLink     = "link"

	ActionScore   = "score"
	ActionDecline = "decline"

	ModeShadow  = "shadow"
	ModeActive  = "active"
	ModeRetired = "retired"

	AppliesCIT = "cit"
	AppliesMIT = "mit"
	AppliesAll = "all"
)

// Entities a rule can look at. IP is never linked (offices share it), but it can be listed and
// counted.
const (
	EntityCard   = "card"
	EntityDevice = "device"
	EntityIP     = "ip"
	EntityEmail  = "email"
)

// What a velocity rule counts per key within its window.
const (
	CountDistinctCards = "distinct_cards"
	CountAttempts      = "attempts"
	CountDeclines      = "declines"
)

// MaxLinkHops bounds the link search; with the fan-out cap it keeps a check inside its budget.
const MaxLinkHops = 2

// Rule is one version of a rule, as stored.
type Rule struct {
	RuleID      string          `json:"rule_id"`
	Version     int             `json:"version"`
	Kind        string          `json:"kind"`
	Params      json.RawMessage `json:"params"`
	Action      string          `json:"action"`
	Weight      int             `json:"weight"`
	AppliesTo   string          `json:"applies_to"`
	Mode        string          `json:"mode"`
	Note        string          `json:"note,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	ActivatedAt *time.Time      `json:"activated_at,omitempty"`
	RetiredAt   *time.Time      `json:"retired_at,omitempty"`
}

type ListParams struct {
	Entities []string `json:"entities"`
}

type VelocityParams struct {
	Key       string   `json:"key"`
	Count     string   `json:"count"`
	Window    Duration `json:"window"`
	Threshold int      `json:"threshold"`
}

type AmountParams struct {
	Currency       string `json:"currency"`
	ThresholdMinor int64  `json:"threshold_minor"`
}

type LinkParams struct {
	MaxHops int `json:"max_hops"`
}

// Duration is a time.Duration written as "10m" in rule parameters.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration: want a string such as \"10m\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

var ErrInvalidRule = errors.New("invalid rule")

// compiled is a rule version ready to evaluate: its parameters parsed once, at load.
type compiled struct {
	Rule
	list     ListParams
	velocity VelocityParams
	amount   AmountParams
	link     LinkParams
	currency money.Currency
}

// Validate refuses a version that would not compile, when it is created, so the replicas only ever
// load good ones.
func Validate(r Rule) error {
	_, err := compile(r)
	return err
}

// compile checks a rule version and parses its parameters.
func compile(r Rule) (compiled, error) {
	c := compiled{Rule: r}
	bad := func(format string, args ...any) (compiled, error) {
		return compiled{}, fmt.Errorf("%w: %s v%d: %s", ErrInvalidRule, r.RuleID, r.Version, fmt.Sprintf(format, args...))
	}
	if r.RuleID == "" || strings.ContainsAny(r.RuleID, " /") {
		return bad("rule_id is required, without spaces or slashes")
	}
	if r.Action != ActionScore && r.Action != ActionDecline {
		return bad("action must be score or decline")
	}
	if r.Weight < 0 || r.Weight > 100 {
		return bad("weight must be 0..100")
	}
	if r.AppliesTo != AppliesCIT && r.AppliesTo != AppliesMIT && r.AppliesTo != AppliesAll {
		return bad("applies_to must be cit, mit or all")
	}
	strict := func(v any) error {
		dec := json.NewDecoder(strings.NewReader(string(r.Params)))
		dec.DisallowUnknownFields()
		return dec.Decode(v)
	}
	switch r.Kind {
	case KindList:
		if err := strict(&c.list); err != nil {
			return bad("params: %v", err)
		}
		if len(c.list.Entities) == 0 {
			return bad("list needs at least one entity")
		}
		for _, e := range c.list.Entities {
			if !slices.Contains([]string{EntityCard, EntityDevice, EntityIP, EntityEmail}, e) {
				return bad("unknown entity %q", e)
			}
		}
	case KindVelocity:
		if err := strict(&c.velocity); err != nil {
			return bad("params: %v", err)
		}
		v := c.velocity
		if !slices.Contains([]string{EntityCard, EntityDevice, EntityIP, EntityEmail}, v.Key) {
			return bad("unknown key %q", v.Key)
		}
		if !slices.Contains([]string{CountDistinctCards, CountAttempts, CountDeclines}, v.Count) {
			return bad("unknown count %q", v.Count)
		}
		if v.Key == EntityCard && v.Count == CountDistinctCards {
			return bad("a card is always one distinct card")
		}
		if v.Window <= 0 || v.Threshold < 0 {
			return bad("window must be positive and threshold not negative")
		}
	case KindAmount:
		if err := strict(&c.amount); err != nil {
			return bad("params: %v", err)
		}
		cur, err := money.ParseCurrency(c.amount.Currency)
		if err != nil || c.amount.ThresholdMinor <= 0 {
			return bad("a known currency and a positive threshold_minor are required")
		}
		c.currency = cur
	case KindLink:
		if err := strict(&c.link); err != nil {
			return bad("params: %v", err)
		}
		if c.link.MaxHops < 1 || c.link.MaxHops > MaxLinkHops {
			return bad("max_hops must be 1..%d", MaxLinkHops)
		}
	default:
		return bad("unknown kind %q", r.Kind)
	}
	return c, nil
}

// counter names one velocity count: what is counted under which key within which window.
type counter struct {
	Key    string
	Count  string
	Window time.Duration
}

func (c compiled) counter() counter {
	return counter{Key: c.velocity.Key, Count: c.velocity.Count, Window: time.Duration(c.velocity.Window)}
}

// Signals are what the rules of one check look at, gathered before any rule runs.
type Signals struct {
	MerchantInitiated bool
	Amount            money.Amount
	// Present says which entities the request carried; a missing one makes no rule fire.
	Present map[string]bool
	Blocked map[string]bool
	Counts  map[counter]int
	// LinkHops is the distance to the nearest blocked entity through the link graph; 0 when
	// none was found within the search.
	LinkHops int
}

func (c compiled) applies(sig Signals) bool {
	switch c.AppliesTo {
	case AppliesCIT:
		return !sig.MerchantInitiated
	case AppliesMIT:
		return sig.MerchantInitiated
	default:
		return true
	}
}

func (c compiled) fires(sig Signals) bool {
	if !c.applies(sig) {
		return false
	}
	switch c.Kind {
	case KindList:
		return slices.ContainsFunc(c.list.Entities, func(e string) bool { return sig.Blocked[e] })
	case KindVelocity:
		return sig.Present[c.velocity.Key] && sig.Counts[c.counter()] > c.velocity.Threshold
	case KindAmount:
		return sig.Amount.Currency == c.currency && sig.Amount.Minor >= c.amount.ThresholdMinor
	case KindLink:
		return sig.LinkHops >= 1 && sig.LinkHops <= c.link.MaxHops
	default:
		return false
	}
}

type Scoring struct {
	Version     int       `json:"version"`
	ChallengeAt int       `json:"challenge_at"`
	DeclineAt   int       `json:"decline_at"`
	Note        string    `json:"note,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

func (s Scoring) Validate() error {
	if s.ChallengeAt < 1 || s.DeclineAt > 100 || s.ChallengeAt > s.DeclineAt {
		return fmt.Errorf("%w: thresholds must satisfy 1 <= challenge_at <= decline_at <= 100", ErrInvalidRule)
	}
	return nil
}

// Hit is a rule version that fired on a check.
type Hit struct {
	RuleID  string `json:"rule_id"`
	Version int    `json:"version"`
	Mode    string `json:"mode"`
}

// Verdict is the answer of one rule set: the decision, the score, and the rules that fired.
type Verdict struct {
	Decision Decision
	Score    int
	Fired    []compiled
}

// decide runs one set of rules (the active ones, or the active ones with the shadow versions in
// their place) and turns the fired rules into a decision.
//
//	any fired decline rule        → decline
//	score ≥ decline_at            → decline
//	CIT and policy always         → challenge
//	CIT, policy risk, score ≥ challenge_at → challenge
//	otherwise                     → approve (an MIT in the challenge band too: no cardholder)
func decide(rules []compiled, sc Scoring, sig Signals, policy string) Verdict {
	var v Verdict
	declined := false
	for _, r := range rules {
		if !r.fires(sig) {
			continue
		}
		v.Fired = append(v.Fired, r)
		if r.Action == ActionDecline {
			declined = true
		} else {
			v.Score += r.Weight
		}
	}
	v.Score = min(v.Score, 100)
	switch {
	case declined || v.Score >= sc.DeclineAt:
		v.Decision = Decline
	case !sig.MerchantInitiated && policy == ThreeDSAlways:
		v.Decision = Challenge
	case !sig.MerchantInitiated && policy == ThreeDSRisk && v.Score >= sc.ChallengeAt:
		v.Decision = Challenge
	default:
		v.Decision = Approve
	}
	return v
}

func ruleNames(rules []compiled) []string {
	out := make([]string, len(rules))
	for i, r := range rules {
		out[i] = r.RuleID
	}
	return out
}
