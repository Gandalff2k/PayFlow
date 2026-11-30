package antifraud

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var BlocklistKinds = []string{"card", "device", "ip", "email"}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

type Request struct {
	PaymentID  uuid.UUID
	MerchantID string
	Amount     money.Amount
	CardToken  string
	// CardFingerprint is vault's; empty from a payments version that does not send it.
	CardFingerprint string
	Email           string
	IP              string
	DeviceID        string
}

// Card is what card rules count and match: the fingerprint, so that one card tokenized twice is
// one card, or the token when no fingerprint came.
func (r Request) Card() string {
	if r.CardFingerprint != "" {
		return r.CardFingerprint
	}
	return r.CardToken
}

type Record struct {
	PaymentID       uuid.UUID    `json:"payment_id"`
	MerchantID      string       `json:"merchant_id"`
	Decision        Decision     `json:"decision"`
	Rules           []string     `json:"rules"`
	CardToken       string       `json:"card_token"`
	CardFingerprint string       `json:"card_fingerprint,omitempty"`
	DeviceID        string       `json:"device_id,omitempty"`
	IP              string       `json:"ip,omitempty"`
	Email           string       `json:"email,omitempty"`
	DeviceCards     int          `json:"device_cards"`
	IPCards         int          `json:"ip_cards"`
	Amount          money.Amount `json:"amount"`
	LatencyUS       int          `json:"latency_us"`
	CreatedAt       time.Time    `json:"created_at"`
}

const recordColumns = `payment_id, merchant_id, decision, rules, card_token, coalesce(card_fingerprint, ''),
	coalesce(device_id, ''), coalesce(ip, ''),
	coalesce(email, ''), device_cards, ip_cards, amount_minor, currency, latency_us, created_at`

func scanRecord(row pgx.Row) (Record, error) {
	var (
		r        Record
		minor    int64
		currency string
	)
	err := row.Scan(&r.PaymentID, &r.MerchantID, &r.Decision, &r.Rules, &r.CardToken, &r.CardFingerprint, &r.DeviceID, &r.IP,
		&r.Email, &r.DeviceCards, &r.IPCards, &minor, &currency, &r.LatencyUS, &r.CreatedAt)
	if err != nil {
		return Record{}, err
	}
	cur, err := money.ParseCurrency(currency)
	if err != nil {
		return Record{}, err
	}
	r.Amount, r.CreatedAt = money.New(minor, cur), r.CreatedAt.UTC()
	if r.Rules == nil {
		r.Rules = []string{}
	}
	return r, nil
}

func (s *Store) Decision(ctx context.Context, paymentID uuid.UUID) (Record, bool, error) {
	r, err := scanRecord(s.pool.QueryRow(ctx, `SELECT `+recordColumns+` FROM decisions WHERE payment_id = $1`, paymentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Record{}, false, nil
	}
	if err != nil {
		return Record{}, false, fmt.Errorf("load decision %s: %w", paymentID, err)
	}
	return r, true, nil
}

// SaveDecision stores r unless the payment already has a decision, and returns the one stored.
func (s *Store) SaveDecision(ctx context.Context, r Record) (Record, error) {
	saved, err := scanRecord(s.pool.QueryRow(ctx, `
		INSERT INTO decisions (payment_id, merchant_id, decision, rules, card_token, card_fingerprint, device_id, ip,
		                       email, device_cards, ip_cards, amount_minor, currency, latency_us)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), NULLIF($8, ''), NULLIF($9, ''), $10, $11, $12, $13, $14)
		ON CONFLICT (payment_id) DO NOTHING
		RETURNING `+recordColumns,
		r.PaymentID, r.MerchantID, r.Decision, r.Rules, r.CardToken, r.CardFingerprint, r.DeviceID, r.IP, r.Email,
		r.DeviceCards, r.IPCards, r.Amount.Minor, r.Amount.Currency.Code(), r.LatencyUS))
	if errors.Is(err, pgx.ErrNoRows) {
		existing, _, loadErr := s.Decision(ctx, r.PaymentID)
		return existing, loadErr
	}
	if err != nil {
		return Record{}, fmt.Errorf("save decision %s: %w", r.PaymentID, err)
	}
	return saved, nil
}

func (s *Store) Blocklisted(ctx context.Context, req Request) (bool, error) {
	var hit bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM blocklist WHERE (kind, value) IN
			(('card', $1), ('device', $2), ('ip', $3), ('email', $4)))`,
		req.Card(), req.DeviceID, req.IP, req.Email).Scan(&hit)
	if err != nil {
		return false, fmt.Errorf("blocklist: %w", err)
	}
	return hit, nil
}

func (s *Store) ListDecisions(ctx context.Context, merchantID string, limit int) ([]Record, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+recordColumns+` FROM decisions WHERE merchant_id = $1 ORDER BY created_at DESC LIMIT $2`,
		merchantID, limit)
	if err != nil {
		return nil, fmt.Errorf("list decisions: %w", err)
	}
	defer rows.Close()
	out := []Record{}
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("scan decision: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

type BlocklistEntry struct {
	Kind      string    `json:"kind"`
	Value     string    `json:"value"`
	Reason    string    `json:"reason"`
	CreatedAt time.Time `json:"created_at"`
}

func (s *Store) Block(ctx context.Context, e BlocklistEntry) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO blocklist (kind, value, reason) VALUES ($1, $2, $3)
		ON CONFLICT (kind, value) DO UPDATE SET reason = EXCLUDED.reason`, e.Kind, e.Value, e.Reason)
	if err != nil {
		return fmt.Errorf("block %s %s: %w", e.Kind, e.Value, err)
	}
	return nil
}

func (s *Store) Unblock(ctx context.Context, kind, value string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM blocklist WHERE kind = $1 AND value = $2`, kind, value)
	if err != nil {
		return false, fmt.Errorf("unblock %s %s: %w", kind, value, err)
	}
	return tag.RowsAffected() > 0, nil
}

func (s *Store) Blocklist(ctx context.Context) ([]BlocklistEntry, error) {
	rows, err := s.pool.Query(ctx, `SELECT kind, value, reason, created_at FROM blocklist ORDER BY created_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("list blocklist: %w", err)
	}
	defer rows.Close()
	out := []BlocklistEntry{}
	for rows.Next() {
		var e BlocklistEntry
		if err := rows.Scan(&e.Kind, &e.Value, &e.Reason, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan blocklist: %w", err)
		}
		e.CreatedAt = e.CreatedAt.UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}
