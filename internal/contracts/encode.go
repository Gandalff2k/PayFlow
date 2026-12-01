package contracts

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
)

const SchemaVersion = 1

// Message is an encoded integration event, ready for an outbox row.
type Message struct {
	Topic   string
	Key     string
	Payload []byte
	Headers map[string]string
}

// Event describes one integration event before encoding. The aggregate id is the correlation id
// and, unless Key is set, the Kafka key: every event of one payment or subscription shares it.
type Event struct {
	Topic string
	// Key overrides the Kafka key when the topic is keyed by another aggregate (disputes by payment).
	Key          string
	Type         string
	AggregateID  uuid.UUID
	AggregateSeq int
	CausationID  string
	OccurredAt   time.Time
	Producer     string
	Data         any
}

func Encode(e Event) (Message, error) {
	data, err := json.Marshal(e.Data)
	if err != nil {
		return Message{}, fmt.Errorf("encode %s: %w", e.Type, err)
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return Message{}, fmt.Errorf("event id: %w", err)
	}
	payload, err := json.Marshal(Envelope{
		EventID: eventID, Type: e.Type, SchemaVersion: SchemaVersion,
		AggregateID: e.AggregateID, AggregateSeq: e.AggregateSeq,
		CorrelationID: e.AggregateID.String(), CausationID: e.CausationID,
		OccurredAt: e.OccurredAt.UTC(), Producer: e.Producer, Data: data,
	})
	if err != nil {
		return Message{}, fmt.Errorf("encode envelope: %w", err)
	}
	key := e.Key
	if key == "" {
		key = e.AggregateID.String()
	}
	return Message{
		Topic: e.Topic, Key: key, Payload: payload,
		Headers: map[string]string{
			HeaderType:          e.Type,
			HeaderSchemaVersion: strconv.Itoa(SchemaVersion),
			HeaderEventID:       eventID.String(),
			HeaderCorrelationID: e.AggregateID.String(),
		},
	}, nil
}
