package antifraud

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func rule(t testing.TB, id, kind, params, action string, weight int) compiled {
	t.Helper()
	c, err := compile(Rule{RuleID: id, Version: 1, Kind: kind, Params: json.RawMessage(params), Action: action, Weight: weight, AppliesTo: AppliesAll, Mode: ModeActive})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// The original rules as seeded by migration 00005.
func v1Rules(t testing.TB) []compiled {
	return []compiled{
		rule(t, RuleBlocklist, KindList, `{"entities": ["card", "device", "ip", "email"]}`, ActionDecline, 0),
		rule(t, RuleDeviceCardVelocity, KindVelocity, `{"key": "device", "count": "distinct_cards", "window": "10m", "threshold": 3}`, ActionDecline, 0),
		rule(t, RuleIPCardVelocity, KindVelocity, `{"key": "ip", "count": "distinct_cards", "window": "10m", "threshold": 5}`, ActionDecline, 0),
	}
}

var defaultScoring = Scoring{ChallengeAt: 40, DeclineAt: 80}

// v1Evaluate is the Go code the data rules replace, kept here as the reference.
func v1Evaluate(blocked bool, deviceCards, ipCards int) (Decision, []string) {
	var fired []string
	if blocked {
		fired = append(fired, RuleBlocklist)
	}
	if deviceCards > 3 {
		fired = append(fired, RuleDeviceCardVelocity)
	}
	if ipCards > 5 {
		fired = append(fired, RuleIPCardVelocity)
	}
	if len(fired) > 0 {
		return Decline, fired
	}
	return Approve, nil
}

func TestDataRulesDecideAsTheStage4Code(t *testing.T) {
	rules := v1Rules(t)
	device := counter{Key: EntityDevice, Count: CountDistinctCards, Window: 10 * time.Minute}
	ip := counter{Key: EntityIP, Count: CountDistinctCards, Window: 10 * time.Minute}
	rapid.Check(t, func(t *rapid.T) {
		blockedKind := rapid.SampledFrom([]string{"", EntityCard, EntityDevice, EntityIP, EntityEmail}).Draw(t, "blocked")
		hasDevice, hasIP := rapid.Bool().Draw(t, "device"), rapid.Bool().Draw(t, "ip")
		sig := Signals{
			Present: map[string]bool{EntityCard: true, EntityDevice: hasDevice, EntityIP: hasIP, EntityEmail: true},
			Blocked: map[string]bool{blockedKind: blockedKind != ""},
			Counts:  map[counter]int{},
			Amount:  money.New(rapid.Int64Range(1, 1_000_000).Draw(t, "amount"), money.USD),
		}
		// A missing signal counts 0, as in the Go version.
		deviceCards, ipCards := 0, 0
		if hasDevice {
			deviceCards = rapid.IntRange(1, 10).Draw(t, "device cards")
			sig.Counts[device] = deviceCards
		}
		if hasIP {
			ipCards = rapid.IntRange(1, 10).Draw(t, "ip cards")
			sig.Counts[ip] = ipCards
		}
		want, wantRules := v1Evaluate(blockedKind != "", deviceCards, ipCards)
		got := decide(rules, defaultScoring, sig, "")
		if got.Decision != want || !slices.Equal(ruleNames(got.Fired), wantRules) && len(wantRules)+len(got.Fired) > 0 {
			t.Fatalf("data rules %s %v, Go version %s %v", got.Decision, ruleNames(got.Fired), want, wantRules)
		}
	})
}

func TestScoringBands(t *testing.T) {
	link := rule(t, "link", KindLink, `{"max_hops": 2}`, ActionScore, 50)
	big := rule(t, "big", KindAmount, `{"currency": "USD", "threshold_minor": 100000}`, ActionScore, 30)
	rules := []compiled{link, big}
	sig := func(hops int, amount int64, mit bool) Signals {
		return Signals{LinkHops: hops, Amount: money.New(amount, money.USD), MerchantInitiated: mit}
	}
	cases := []struct {
		name   string
		sig    Signals
		policy string
		want   Decision
		score  int
	}{
		{"nothing fires", sig(0, 100, false), ThreeDSRisk, Approve, 0},
		{"challenge band, risk policy", sig(1, 100, false), ThreeDSRisk, Challenge, 50},
		{"challenge band, no policy", sig(1, 100, false), "", Approve, 50},
		{"challenge band, never", sig(2, 100, false), ThreeDSNever, Approve, 50},
		{"always challenges a clean CIT", sig(0, 100, false), ThreeDSAlways, Challenge, 0},
		{"two signals reach decline", sig(1, 200000, false), ThreeDSRisk, Decline, 80},
		{"MIT in the challenge band is approved", sig(1, 100, true), ThreeDSRisk, Approve, 50},
		{"MIT under always is approved", sig(0, 100, true), ThreeDSAlways, Approve, 0},
		{"beyond max hops", sig(3, 100, false), ThreeDSRisk, Approve, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := decide(rules, defaultScoring, c.sig, c.policy)
			if got.Decision != c.want || got.Score != c.score {
				t.Fatalf("got %s %d, want %s %d", got.Decision, got.Score, c.want, c.score)
			}
		})
	}
	heavy := rule(t, "heavy", KindLink, `{"max_hops": 1}`, ActionScore, 100)
	if got := decide([]compiled{heavy, link}, defaultScoring, sig(1, 1, false), ""); got.Score != 100 {
		t.Fatalf("score must cap at 100, got %d", got.Score)
	}
}

func TestAppliesTo(t *testing.T) {
	c, err := compile(Rule{RuleID: "cit_only", Version: 1, Kind: KindLink, Params: json.RawMessage(`{"max_hops": 1}`),
		Action: ActionDecline, AppliesTo: AppliesCIT})
	if err != nil {
		t.Fatal(err)
	}
	if !c.fires(Signals{LinkHops: 1}) || c.fires(Signals{LinkHops: 1, MerchantInitiated: true}) {
		t.Fatal("a cit rule must fire on a CIT only")
	}
}

func TestShadowReplacesItsActiveVersion(t *testing.T) {
	strict, err := compile(Rule{RuleID: RuleDeviceCardVelocity, Version: 2, Kind: KindVelocity, Mode: ModeShadow, AppliesTo: AppliesAll,
		Params: json.RawMessage(`{"key": "device", "count": "distinct_cards", "window": "10m", "threshold": 2}`), Action: ActionDecline})
	if err != nil {
		t.Fatal(err)
	}
	rs := &Ruleset{Active: v1Rules(t), Shadow: []compiled{strict}, Scoring: defaultScoring}
	set := rs.withShadow()
	if len(set) != 3 || !slices.ContainsFunc(set, func(c compiled) bool { return c.RuleID == RuleDeviceCardVelocity && c.Version == 2 }) {
		t.Fatalf("shadow set %v", set)
	}
	sig := Signals{Present: map[string]bool{EntityDevice: true}, Counts: map[counter]int{{Key: EntityDevice, Count: CountDistinctCards, Window: 10 * time.Minute}: 3}}
	if a, s := decide(rs.Active, rs.Scoring, sig, ""), decide(set, rs.Scoring, sig, ""); a.Decision != Approve || s.Decision != Decline {
		t.Fatalf("3 cards: active %s, shadow %s", a.Decision, s.Decision)
	}
}

func TestCompileRefusesBadVersions(t *testing.T) {
	good := Rule{RuleID: "r", Version: 1, Kind: KindVelocity, Action: ActionScore, Weight: 10, AppliesTo: AppliesAll,
		Params: json.RawMessage(`{"key": "device", "count": "declines", "window": "5m", "threshold": 2}`)}
	if err := Validate(good); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Rule){
		"unknown kind": func(r *Rule) { r.Kind = "ml" },
		"unknown param": func(r *Rule) {
			r.Params = json.RawMessage(`{"key": "device", "count": "declines", "window": "5m", "threshold": 2, "x": 1}`)
		},
		"bad window": func(r *Rule) {
			r.Params = json.RawMessage(`{"key": "device", "count": "declines", "window": "soon", "threshold": 2}`)
		},
		"cards per card": func(r *Rule) {
			r.Params = json.RawMessage(`{"key": "card", "count": "distinct_cards", "window": "5m", "threshold": 2}`)
		},
		"weight over 100": func(r *Rule) { r.Weight = 101 },
		"bad action":      func(r *Rule) { r.Action = "review" },
		"bad applies_to":  func(r *Rule) { r.AppliesTo = "some" },
		"empty id":        func(r *Rule) { r.RuleID = "" },
		"slash in id":     func(r *Rule) { r.RuleID = "a/b" },
		"link too deep":   func(r *Rule) { r.Kind, r.Params = KindLink, json.RawMessage(`{"max_hops": 3}`) },
		"list of nothing": func(r *Rule) { r.Kind, r.Params = KindList, json.RawMessage(`{"entities": []}`) },
		"amount, no currency": func(r *Rule) {
			r.Kind, r.Params = KindAmount, json.RawMessage(`{"currency": "XXX", "threshold_minor": 5}`)
		},
	} {
		r := good
		change(&r)
		if err := Validate(r); !errors.Is(err, ErrInvalidRule) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := (Scoring{ChallengeAt: 90, DeclineAt: 80}).Validate(); err == nil {
		t.Error("challenge above decline accepted")
	}
}

func TestParseThreeDSPolicy(t *testing.T) {
	got, err := ParseThreeDSPolicy("m_a=always; m_b=never;m_c=risk")
	if err != nil || got["m_a"] != ThreeDSAlways || got["m_b"] != ThreeDSNever || got["m_c"] != ThreeDSRisk || len(got) != 3 {
		t.Fatalf("%v %v", got, err)
	}
	if got, err := ParseThreeDSPolicy(""); err != nil || len(got) != 0 {
		t.Fatalf("empty: %v %v", got, err)
	}
	for _, bad := range []string{"m_a", "m_a=sometimes", "=always"} {
		if _, err := ParseThreeDSPolicy(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}
