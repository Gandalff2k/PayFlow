// Package erasures records, from customers.events, which services applied a customer erasure.
package erasures

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const Name = "payments-erasures"

type Recorder interface {
	ErasureApplied(ctx context.Context, e contracts.CustomerErasureApplied, at time.Time) error
}

type Handler struct {
	Payments Recorder
}

// Handle needs no inbox: recording the same service twice keeps the first time.
func (h Handler) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if env.Type != contracts.TypeCustomerErasureApplied {
		return kafka.Ignored, nil
	}
	var e contracts.CustomerErasureApplied
	if err := json.Unmarshal(env.Data, &e); err != nil {
		return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
	}
	if err := h.Payments.ErasureApplied(ctx, e, env.OccurredAt); err != nil {
		return "", err
	}
	return kafka.Applied, nil
}
