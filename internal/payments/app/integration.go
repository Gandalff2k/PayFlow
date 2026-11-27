package app

import (
	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
)

// integrationMessages turns the domain events just appended into the coarse events other services
// see. p is the state after those events, so totals such as refunded_total are current.
func integrationMessages(p domain.Payment, appended []eventstore.Record) ([]outbox.Message, error) {
	var msgs []outbox.Message
	for _, r := range appended {
		var (
			typ  string
			data any
		)
		approved, _ := p.ApprovedAttempt()
		switch e := r.Event.(type) {
		case domain.PaymentCaptured:
			typ, data = contracts.TypePaymentCaptured, contracts.PaymentCaptured{
				PaymentID: p.ID, MerchantID: p.MerchantID, Amount: e.Amount, Fee: e.Fee,
				Initiator: string(p.Initiator), Bank: approved.Bank, Attempts: len(p.Attempts),
				SubscriptionID: optionalID(p.SubscriptionID), RenewalID: optionalID(p.RenewalID),
			}
		case domain.PaymentDeclined:
			typ, data = contracts.TypePaymentDeclined, contracts.PaymentDeclined{
				PaymentID: p.ID, MerchantID: p.MerchantID, Amount: p.Amount,
				Initiator: string(p.Initiator), Attempts: len(p.Attempts),
				SubscriptionID: optionalID(p.SubscriptionID), RenewalID: optionalID(p.RenewalID),
				Decline: contracts.Decline{Category: string(e.Decline.Category), Code: e.Decline.Code, Bank: e.Decline.Bank},
			}
		case domain.RefundCompleted:
			refund, _ := p.Refund(e.RefundID)
			typ, data = contracts.TypePaymentRefunded, contracts.PaymentRefunded{
				PaymentID: p.ID, RefundID: e.RefundID, MerchantID: p.MerchantID, Amount: e.Amount,
				RefundedTotal: p.Refunded, Bank: approved.Bank, Reason: refund.Reason,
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

func optionalID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func envelope(paymentID uuid.UUID, cause eventstore.Record, typ string, data any) (outbox.Message, error) {
	m, err := contracts.Encode(contracts.Event{
		Topic: contracts.TopicPaymentsEvents, Type: typ, AggregateID: paymentID, AggregateSeq: cause.Version,
		CausationID: cause.EventID.String(), OccurredAt: cause.RecordedAt, Producer: "payments", Data: data,
	})
	if err != nil {
		return outbox.Message{}, err
	}
	return outbox.Message{Topic: m.Topic, Key: m.Key, Payload: m.Payload, Headers: m.Headers}, nil
}
