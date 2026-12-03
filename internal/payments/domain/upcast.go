package domain

import (
	"encoding/json"
)

// upcaster turns a payload of one schema version into the next. Upcasters are pure functions on
// JSON: they read nothing else, so an old event decodes the same way forever.
type upcaster func(payload []byte) ([]byte, error)

// upcasters[type][v] lifts version v to v+1.
var upcasters = map[string]map[int]upcaster{
	RiskAssessed{}.EventType():   {1: riskAssessedV1toV2},
	PaymentCreated{}.EventType(): {1: paymentCreatedV1toV2},
}

// paymentCreatedV1toV2 changes nothing in the payload: v2 moved the customer into
// customer_sealed, which an upcaster cannot do without the key. A v1 customer stays readable in
// plaintext until payments seal-legacy rewrites the event.
func paymentCreatedV1toV2(payload []byte) ([]byte, error) { return payload, nil }

// riskAssessedV1toV2: v1 recorded the ids of the rules that fired; v2 records each rule's version
// and the ruleset's. Versions recorded before stage 10 are unknown, so they become 0.
func riskAssessedV1toV2(payload []byte) ([]byte, error) {
	var v1 map[string]json.RawMessage
	if err := json.Unmarshal(payload, &v1); err != nil {
		return nil, err
	}
	if raw, ok := v1["rules"]; ok {
		var names []string
		if err := json.Unmarshal(raw, &names); err != nil {
			return nil, err
		}
		hits := make([]RuleHit, len(names))
		for i, n := range names {
			hits[i] = RuleHit{Rule: n}
		}
		b, err := json.Marshal(hits)
		if err != nil {
			return nil, err
		}
		delete(v1, "rules")
		v1["hits"] = b
	}
	return json.Marshal(v1)
}
