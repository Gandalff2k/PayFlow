package app

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

// snapshot is a payment plus the times the API shows, both derived from the stream.
// snapshot is a payment's state plus what the app derives from event times. records holds the
// events it was built from: all of them after a full load, only those after the stored snapshot
// otherwise (see state.go), so only a full load may render the timeline.
type snapshot struct {
	payment   domain.Payment
	records   []eventstore.Record
	createdAt time.Time
	updatedAt time.Time
	// chargeStart starts the payment's time budget: its creation, or the end of its 3DS challenge.
	chargeStart   time.Time
	authStartedAt time.Time
	refundCreated map[uuid.UUID]time.Time
	refundUpdated map[uuid.UUID]time.Time
}

func newSnapshot(records []eventstore.Record) snapshot {
	return snapshot{refundCreated: map[uuid.UUID]time.Time{}, refundUpdated: map[uuid.UUID]time.Time{}}.extend(records)
}

// extend applies records that follow s and returns the new state; s is not changed.
func (s snapshot) extend(records []eventstore.Record) snapshot {
	next := s
	next.records = append(slices.Clone(s.records), records...)
	next.refundCreated, next.refundUpdated = maps.Clone(s.refundCreated), maps.Clone(s.refundUpdated)
	for _, r := range records {
		next.payment = domain.Apply(next.payment, r.Event)
		if next.createdAt.IsZero() {
			next.createdAt, next.chargeStart = r.RecordedAt, r.RecordedAt
		}
		next.updatedAt = r.RecordedAt
		switch e := r.Event.(type) {
		case domain.AuthenticationRequired:
			next.authStartedAt = r.RecordedAt
		case domain.AuthenticationCompleted:
			next.chargeStart = r.RecordedAt
		case domain.RefundStarted:
			next.refundCreated[e.RefundID] = r.RecordedAt
			next.refundUpdated[e.RefundID] = r.RecordedAt
		case domain.RefundCompleted:
			next.refundUpdated[e.RefundID] = r.RecordedAt
		case domain.RefundFailed:
			next.refundUpdated[e.RefundID] = r.RecordedAt
		}
	}
	return next
}

type PaymentJSON struct {
	ID          uuid.UUID       `json:"id"`
	MerchantID  string          `json:"merchant_id"`
	Status      domain.Status   `json:"status"`
	Amount      money.Amount    `json:"amount"`
	Fee         *money.Amount   `json:"fee"`
	Refunded    money.Amount    `json:"refunded"`
	Decline     *domain.Decline `json:"decline"`
	Description string          `json:"description,omitempty"`
	Customer    domain.Customer `json:"customer,omitzero"`
	// Absent for payments created before vault and for tokens vault did not resolve.
	Card      domain.CardSummary `json:"card,omitzero"`
	Initiator string             `json:"initiator"`
	// NextAction tells the merchant where to send the customer while the payment requires action.
	NextAction *NextActionJSON `json:"next_action,omitempty"`
	// ThreeDS is the payment's challenge, once one was asked for.
	ThreeDS *ThreeDSJSON `json:"three_ds,omitempty"`
	// Absent for payments created before antifraud existed.
	Risk *RiskJSON `json:"risk,omitempty"`
	// Renewals only.
	SubscriptionID *uuid.UUID      `json:"subscription_id,omitempty"`
	RenewalID      *uuid.UUID      `json:"renewal_id,omitempty"`
	Attempts       []AttemptJSON   `json:"attempts"`
	Disputes       []DisputeJSON   `json:"disputes,omitempty"`
	Refunds        []RefundJSON    `json:"refunds"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	Timeline       []TimelineEntry `json:"timeline,omitempty"`
}

type NextActionJSON struct {
	Type         string    `json:"type"`
	ChallengeID  string    `json:"challenge_id"`
	ChallengeURL string    `json:"challenge_url"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type ThreeDSJSON struct {
	ChallengeID string `json:"challenge_id"`
	Reason      string `json:"reason"`
	Result      string `json:"result,omitempty"`
}

type AttemptJSON struct {
	ID        uuid.UUID            `json:"id"`
	Bank      string               `json:"bank"`
	Status    domain.AttemptStatus `json:"status"`
	Decline   *domain.Decline      `json:"decline,omitempty"`
	Inquiries int                  `json:"inquiries"`
}

type RefundJSON struct {
	ID          uuid.UUID           `json:"id"`
	PaymentID   uuid.UUID           `json:"payment_id"`
	Status      domain.RefundStatus `json:"status"`
	Amount      money.Amount        `json:"amount"`
	Reason      string              `json:"reason,omitempty"`
	FailureCode string              `json:"failure_code,omitempty"`
	CreatedAt   time.Time           `json:"created_at"`
	UpdatedAt   time.Time           `json:"updated_at"`
}

type TimelineEntry struct {
	Version    int             `json:"version"`
	Type       string          `json:"type"`
	RecordedAt time.Time       `json:"recorded_at"`
	Data       json.RawMessage `json:"data"`
}

func (s snapshot) paymentJSON() PaymentJSON {
	p := s.payment
	out := PaymentJSON{
		ID: p.ID, MerchantID: p.MerchantID, Status: p.Status, Amount: p.Amount,
		Refunded: p.Refunded, Decline: p.Decline, Description: p.Description, Customer: p.Customer, Card: p.Card, Risk: riskJSON(p.Risk),
		Initiator: string(p.Initiator), SubscriptionID: optionalID(p.SubscriptionID), RenewalID: optionalID(p.RenewalID),
		Attempts: []AttemptJSON{}, Refunds: []RefundJSON{}, CreatedAt: s.createdAt, UpdatedAt: s.updatedAt,
	}
	for _, a := range p.Attempts {
		out.Attempts = append(out.Attempts, AttemptJSON{ID: a.ID, Bank: a.Bank, Status: a.Status, Decline: a.Decline, Inquiries: a.Inquiries})
	}
	if feeKnown(p.Status) {
		fee := p.Fee
		out.Fee = &fee
	}
	if a := p.Authentication; a != nil {
		out.ThreeDS = &ThreeDSJSON{ChallengeID: a.ID, Reason: a.Reason, Result: a.Result}
		if p.Status == domain.StatusRequiresAction {
			out.NextAction = &NextActionJSON{Type: "three_ds_challenge", ChallengeID: a.ID, ChallengeURL: a.URL, ExpiresAt: a.ExpiresAt}
		}
	}
	for _, r := range p.Refunds {
		out.Refunds = append(out.Refunds, s.refundJSON(r))
	}
	for _, d := range p.Disputes {
		out.Disputes = append(out.Disputes, DisputeJSON{ID: d.ID, Status: d.Status, Amount: d.Amount})
	}
	return out
}

// RiskJSON keeps "rules" (ids) from before rule versions were recorded next to the versions in "hits".
type RiskJSON struct {
	domain.Risk
	Rules []string `json:"rules,omitempty"`
}

func riskJSON(r *domain.Risk) *RiskJSON {
	if r == nil {
		return nil
	}
	return &RiskJSON{Risk: *r, Rules: r.RuleNames()}
}

func feeKnown(s domain.Status) bool {
	return s != domain.StatusProcessing && s != domain.StatusRequiresAction && s != domain.StatusDeclined
}

type DisputeJSON struct {
	ID     uuid.UUID            `json:"id"`
	Status domain.DisputeStatus `json:"status"`
	Amount money.Amount         `json:"amount"`
}

func (s snapshot) refundJSON(r domain.Refund) RefundJSON {
	return RefundJSON{
		ID: r.ID, PaymentID: s.payment.ID, Status: r.Status, Amount: r.Amount, Reason: r.Reason,
		FailureCode: r.FailureCode, CreatedAt: s.refundCreated[r.ID], UpdatedAt: s.refundUpdated[r.ID],
	}
}

func (s snapshot) timeline() ([]TimelineEntry, error) {
	out := make([]TimelineEntry, 0, len(s.records))
	for _, r := range s.records {
		data := r.Payload
		if _, ok := r.Event.(domain.PaymentCreated); ok {
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(r.Payload, &fields); err != nil {
				return nil, fmt.Errorf("timeline: %w", err)
			}
			// The customer is shown once, opened, at the top of the payment.
			delete(fields, "card_token")
			delete(fields, "customer")
			delete(fields, "customer_sealed")
			var err error
			if data, err = json.Marshal(fields); err != nil {
				return nil, fmt.Errorf("timeline: %w", err)
			}
		}
		out = append(out, TimelineEntry{Version: r.Version, Type: r.Type, RecordedAt: r.RecordedAt, Data: data})
	}
	return out, nil
}

// paymentRow is a payment_view row as the stream says it should be.
type paymentRow struct {
	ID              uuid.UUID
	MerchantID      string
	Status          string
	AmountMinor     int64
	Currency        string
	FeeMinor        *int64
	RefundedMinor   int64
	DeclineCategory *string
	DeclineCode     *string
	Bank            *string
	RiskScore       *int
	ThreeDSResult   *string
	Version         int
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type refundRow struct {
	ID          uuid.UUID
	PaymentID   uuid.UUID
	Status      string
	AmountMinor int64
	Currency    string
	Reason      *string
	FailureCode *string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

func (s snapshot) viewRows() (paymentRow, []refundRow) {
	p := s.payment
	row := paymentRow{
		ID: p.ID, MerchantID: p.MerchantID, Status: string(p.Status), AmountMinor: p.Amount.Minor,
		Currency: p.Amount.Currency.Code(), RefundedMinor: p.Refunded.Minor, Version: p.Version,
		CreatedAt: s.createdAt, UpdatedAt: s.updatedAt,
	}
	if d := p.Decline; d != nil {
		c, code := string(d.Category), d.Code
		row.DeclineCategory, row.DeclineCode = &c, &code
	}
	if feeKnown(p.Status) {
		fee := p.Fee.Minor
		row.FeeMinor = &fee
	}
	if n := len(p.Attempts); n > 0 {
		b := p.Attempts[n-1].Bank
		row.Bank = &b
	}
	if p.Risk != nil && !p.Risk.Unavailable {
		score := p.Risk.Score
		row.RiskScore = &score
	}
	if a := p.Authentication; a != nil && a.Result != "" {
		r := a.Result
		row.ThreeDSResult = &r
	}
	refunds := make([]refundRow, 0, len(p.Refunds))
	for _, r := range p.Refunds {
		refunds = append(refunds, refundRow{
			ID: r.ID, PaymentID: p.ID, Status: string(r.Status), AmountMinor: r.Amount.Minor, Currency: r.Amount.Currency.Code(),
			Reason: nonEmpty(r.Reason), FailureCode: nonEmpty(r.FailureCode),
			CreatedAt: s.refundCreated[r.ID], UpdatedAt: s.refundUpdated[r.ID],
		})
	}
	return row, refunds
}

func nonEmpty(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

// project keeps payment_view and refund_view equal to the stream; it runs in the append's
// transaction so list reads are never behind. A row only moves forward: rebuild-views, reading a
// stream while a live append projects a newer version, cannot write the older one over it.
// It reports whether the rows were written.
func project(ctx context.Context, tx pgx.Tx, s snapshot) (bool, error) {
	row, refunds := s.viewRows()
	tag, err := tx.Exec(ctx, `
		INSERT INTO payment_view (id, merchant_id, status, amount_minor, currency, fee_minor, refunded_minor,
		                          decline_category, decline_code, bank, risk_score, three_ds_result, version, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
		ON CONFLICT (id) DO UPDATE SET
			status = EXCLUDED.status, fee_minor = EXCLUDED.fee_minor, refunded_minor = EXCLUDED.refunded_minor,
			decline_category = EXCLUDED.decline_category, decline_code = EXCLUDED.decline_code,
			bank = EXCLUDED.bank, risk_score = EXCLUDED.risk_score, three_ds_result = EXCLUDED.three_ds_result,
			version = EXCLUDED.version, updated_at = EXCLUDED.updated_at
		WHERE payment_view.version <= EXCLUDED.version`,
		row.ID, row.MerchantID, row.Status, row.AmountMinor, row.Currency, row.FeeMinor, row.RefundedMinor,
		row.DeclineCategory, row.DeclineCode, row.Bank, row.RiskScore, row.ThreeDSResult, row.Version, row.CreatedAt, row.UpdatedAt)
	if err != nil {
		return false, fmt.Errorf("project payment %s: %w", row.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	for _, r := range refunds {
		_, err := tx.Exec(ctx, `
			INSERT INTO refund_view (id, payment_id, status, amount_minor, currency, reason, failure_code, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (id) DO UPDATE SET
				status = EXCLUDED.status, failure_code = EXCLUDED.failure_code, updated_at = EXCLUDED.updated_at`,
			r.ID, r.PaymentID, r.Status, r.AmountMinor, r.Currency, r.Reason, r.FailureCode, r.CreatedAt, r.UpdatedAt)
		if err != nil {
			return false, fmt.Errorf("project refund %s: %w", r.ID, err)
		}
	}
	return true, nil
}

func loadSnapshot(ctx context.Context, q db.Querier, id uuid.UUID) (snapshot, error) {
	records, err := eventstore.Load(ctx, q, id)
	if err != nil {
		return snapshot{}, err
	}
	return newSnapshot(records), nil
}

type PaymentSummary struct {
	ID            uuid.UUID     `json:"id"`
	MerchantID    string        `json:"merchant_id"`
	Status        string        `json:"status"`
	Amount        money.Amount  `json:"amount"`
	Fee           *money.Amount `json:"fee"`
	Refunded      money.Amount  `json:"refunded"`
	Bank          *string       `json:"bank"`
	RiskScore     *int          `json:"risk_score"`
	ThreeDSResult *string       `json:"three_ds_result"`
	CreatedAt     time.Time     `json:"created_at"`
	UpdatedAt     time.Time     `json:"updated_at"`
}

func listPayments(ctx context.Context, q db.Querier, merchantID, bank string, before *uuid.UUID, limit int) ([]PaymentSummary, error) {
	rows, err := q.Query(ctx, `
		SELECT id, merchant_id, status, amount_minor, currency, fee_minor, refunded_minor, bank, risk_score, three_ds_result,
		       created_at, updated_at
		FROM payment_view
		WHERE merchant_id = $1 AND ($2::uuid IS NULL OR id < $2) AND ($4 = '' OR bank = $4)
		ORDER BY id DESC
		LIMIT $3`, merchantID, before, limit, bank)
	if err != nil {
		return nil, fmt.Errorf("list payments: %w", err)
	}
	defer rows.Close()
	out := []PaymentSummary{}
	for rows.Next() {
		var (
			s        PaymentSummary
			amount   int64
			currency string
			fee      *int64
			refunded int64
		)
		if err := rows.Scan(&s.ID, &s.MerchantID, &s.Status, &amount, &currency, &fee, &refunded, &s.Bank, &s.RiskScore,
			&s.ThreeDSResult, &s.CreatedAt, &s.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan payment: %w", err)
		}
		s.CreatedAt, s.UpdatedAt = s.CreatedAt.UTC(), s.UpdatedAt.UTC()
		cur, err := money.ParseCurrency(currency)
		if err != nil {
			return nil, err
		}
		s.Amount, s.Refunded = money.New(amount, cur), money.New(refunded, cur)
		if fee != nil {
			f := money.New(*fee, cur)
			s.Fee = &f
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list payments: %w", err)
	}
	return out, nil
}
