package app

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"pgregory.net/rapid"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

// randomStream drives a payment through random commands, as the domain's property test does, and
// returns its records with increasing times.
func randomStream(t *rapid.T) []eventstore.Record {
	banks := []string{"bank_a", "bank_b", "bank_c"}
	total := rapid.Int64Range(1, 100_000).Draw(t, "amount")
	var (
		p       domain.Payment
		records []eventstore.Record
	)
	at := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	apply := func(cmd domain.Command) {
		events, err := domain.Decide(p, cmd)
		if err != nil {
			return
		}
		for _, e := range events {
			p = domain.Apply(p, e)
			at = at.Add(time.Duration(rapid.IntRange(1, 5000).Draw(t, "gap")) * time.Millisecond)
			records = append(records, eventstore.Record{Version: p.Version, Type: e.EventType(), Event: e, RecordedAt: at})
		}
	}
	next := func() *domain.NextAttempt {
		return &domain.NextAttempt{AttemptID: uuid.New(), Bank: rapid.SampledFrom(banks).Draw(t, "bank")}
	}
	risk := rapid.SampledFrom([]domain.Risk{
		{Decision: domain.RiskApprove, Hits: []domain.RuleHit{{Rule: "r", Version: 2}}, RulesetVersion: 7, Score: 30},
		{Decision: domain.RiskChallenge, Score: 50},
	}).Draw(t, "risk")
	apply(domain.Create{
		PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m", Initiator: domain.InitiatorCustomer,
		Amount: money.New(total, money.USD), CardToken: "tok", Bank: "bank_a", Risk: risk,
		Challenge: &domain.Challenge{ID: uuid.NewString(), ExpiresAt: at.Add(time.Minute)},
	})
	for range rapid.IntRange(0, 40).Draw(t, "steps") {
		id := p.Attempt().ID
		switch rapid.IntRange(0, 9).Draw(t, "cmd") {
		case 0:
			apply(domain.RecordApproval{AttemptID: id, BankRef: "r", Pricing: domain.Pricing{BPS: 290, FixedMinor: 30}})
		case 1:
			code := rapid.SampledFrom([]string{"do_not_honor", "insufficient_funds", "processing_error"}).Draw(t, "code")
			apply(domain.RecordDecline{AttemptID: id, Code: code, Next: next()})
		case 2:
			apply(domain.RecordTimeout{AttemptID: id})
		case 3:
			apply(domain.RecordInquiry{AttemptID: id, Result: "pending", Reverse: rapid.Bool().Draw(t, "reverse")})
		case 4:
			apply(domain.RecordReversal{AttemptID: id})
		case 5:
			a := money.New(rapid.Int64Range(1, total).Draw(t, "refund"), money.USD)
			apply(domain.StartRefund{RefundID: uuid.New(), Amount: &a})
		case 6:
			if r, ok := p.PendingRefund(); ok {
				apply(domain.RecordRefundResult{RefundID: r.ID, Completed: rapid.Bool().Draw(t, "completed")})
			}
		case 7:
			if left, _ := p.Refundable(); left.Minor > 0 {
				apply(domain.RecordDispute{DisputeID: uuid.New(), Amount: money.New(left.Minor, money.USD),
					Outcome: rapid.SampledFrom([]domain.DisputeStatus{domain.DisputeOpen, domain.DisputeWon, domain.DisputeLost}).Draw(t, "outcome")})
			}
		case 8:
			if p.Authentication != nil {
				result := rapid.SampledFrom([]string{domain.AuthAuthenticated, domain.AuthFailed, domain.AuthAbandoned}).Draw(t, "auth")
				apply(domain.CompleteAuthentication{ChallengeID: p.Authentication.ID, Result: result, Next: *next()})
			}
		case 9:
			apply(domain.RecordDecline{AttemptID: id, Code: domain.CodeAuthenticationRequired, StepUp: &domain.Challenge{ID: uuid.NewString()}})
		}
	}
	return records
}

// A state taken at any version, stored and read back, then extended with the events after it,
// equals the state built from the whole stream.
func TestSnapshotPlusTailEqualsReplay(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		records := randomStream(t)
		full := newSnapshot(records)
		// A snapshot is taken only after an append, so it never holds the empty state.
		cut := rapid.IntRange(1, len(records)).Draw(t, "cut")
		raw, err := encodeState(newSnapshot(records[:cut]))
		if err != nil {
			t.Fatal(err)
		}
		stored, err := decodeState(raw)
		if err != nil {
			t.Fatal(err)
		}
		got := stored.extend(records[cut:])
		got.records, full.records = nil, nil
		if !reflect.DeepEqual(got, full) {
			t.Fatalf("cut at %d of %d:\nsnapshot %+v\nreplay   %+v", cut, len(records), got, full)
		}
	})
}

// The same stream decoded from v1 and from v2 payloads gives the same integration events.
func TestIntegrationEventsDoNotDependOnTheStoredVersion(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		records := randomStream(t)
		legacy := make([]eventstore.Record, len(records))
		for i, r := range records {
			legacy[i] = r
			if v1, ok := asV1(t, r.Event); ok {
				e, upcasted, err := domain.Decode(r.Type, 1, v1)
				if err != nil || upcasted == 0 {
					t.Fatalf("decode v1 %s: %v (upcasted %d)", r.Type, err, upcasted)
				}
				legacy[i].Event = e
			}
		}
		p, old := newSnapshot(records).payment, newSnapshot(legacy).payment
		want, err := integrationMessages(p, records)
		if err != nil {
			t.Fatal(err)
		}
		got, err := integrationMessages(old, legacy)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("%d messages from v1, %d from v2", len(got), len(want))
		}
		for i := range want {
			if got[i].Topic != want[i].Topic || got[i].Key != want[i].Key || !bytes.Equal(withoutEventID(t, got[i].Payload), withoutEventID(t, want[i].Payload)) {
				t.Fatalf("message %d:\nv1 %s\nv2 %s", i, got[i].Payload, want[i].Payload)
			}
		}
	})
}

// asV1 writes an event the way the first schema versions stored it, for the types that changed since.
func asV1(t *rapid.T, e domain.Event) ([]byte, bool) {
	switch ev := e.(type) {
	case domain.RiskAssessed:
		v1 := map[string]any{"decision": ev.Decision, "score": ev.Score, "unavailable": ev.Unavailable}
		var names []string
		for _, h := range ev.Hits {
			names = append(names, h.Rule)
		}
		if names != nil {
			v1["rules"] = names
		}
		b, err := json.Marshal(v1)
		if err != nil {
			t.Fatal(err)
		}
		return b, true
	case domain.PaymentCreated:
		ev.Customer, ev.CustomerSealed = domain.Customer{Email: "old@example.com", IP: "10.0.0.1"}, nil
		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		return b, true
	default:
		return nil, false
	}
}

// withoutEventID drops the envelope's event id, which is new on every encode.
func withoutEventID(t *rapid.T, payload []byte) []byte {
	var env map[string]json.RawMessage
	if err := json.Unmarshal(payload, &env); err != nil {
		t.Fatal(err)
	}
	delete(env, "event_id")
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
