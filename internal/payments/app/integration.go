package app

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
)

const integrationSchemaVersion = 1

// integrationMessages turns the domain events just appended into the coarse events other services
// see. p is the state after those events, so totals such as refunded_total are current.
func integrationMessages(p domain.Payment, appended []eventstore.Record) ([]outbox.Message, error) {
	var msgs []outbox.Message
	for _, r := range appended {
		var (
			typ  string
			data any
		)
		switch e := r.Event.(type) {
		case domain.PaymentCaptured:
			typ, data = contracts.TypePaymentCaptured, contracts.PaymentCaptured{
				PaymentID: p.ID, MerchantID: p.MerchantID, Amount: e.Amount, Fee: e.Fee,
				Initiator: contracts.InitiatorCustomer, Bank: p.Attempt.Bank, Attempts: 1,
			}
		case domain.PaymentDeclined:
			typ, data = contracts.TypePaymentDeclined, contracts.PaymentDeclined{
				PaymentID: p.ID, MerchantID: p.MerchantID, Amount: p.Amount,
				Initiator: contracts.InitiatorCustomer, Attempts: 1,
				Decline: contracts.Decline{Category: string(e.Decline.Category), Code: e.Decline.Code, Bank: e.Decline.Bank},
			}
		case domain.RefundCompleted:
			refund, _ := p.Refund(e.RefundID)
			typ, data = contracts.TypePaymentRefunded, contracts.PaymentRefunded{
				PaymentID: p.ID, RefundID: e.RefundID, MerchantID: p.MerchantID, Amount: e.Amount,
				RefundedTotal: p.Refunded, Bank: p.Attempt.Bank, Reason: refund.Reason,
			}
		default:
			continue
		}
		msg, err := envelope(p.ID, r, typ, data)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

func envelope(paymentID uuid.UUID, cause eventstore.Record, typ string, data any) (outbox.Message, error) {
	rawData, err := json.Marshal(data)
	if err != nil {
		return outbox.Message{}, fmt.Errorf("encode %s: %w", typ, err)
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Message{}, fmt.Errorf("event id: %w", err)
	}
	env := contracts.Envelope{
		EventID: eventID, Type: typ, SchemaVersion: integrationSchemaVersion,
		AggregateID: paymentID, AggregateSeq: cause.Version,
		CorrelationID: paymentID.String(), CausationID: cause.EventID.String(),
		OccurredAt: cause.RecordedAt, Producer: "payments", Data: rawData,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return outbox.Message{}, fmt.Errorf("encode envelope: %w", err)
	}
	return outbox.Message{
		Topic: contracts.TopicPaymentsEvents, Key: paymentID.String(), Payload: payload,
		Headers: map[string]string{
			contracts.HeaderType:          typ,
			contracts.HeaderSchemaVersion: strconv.Itoa(integrationSchemaVersion),
			contracts.HeaderEventID:       eventID.String(),
			contracts.HeaderCorrelationID: paymentID.String(),
		},
	}, nil
}
