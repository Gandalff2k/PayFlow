package antifraud

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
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
	// MerchantInitiated: a renewal, with no cardholder present to challenge.
	MerchantInitiated bool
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
	Score           int          `json:"score"`
	// ShadowDecision is what the decision would have been with the shadow versions in use.
	ShadowDecision Decision `json:"shadow_decision,omitempty"`
	RulesetVersion int64    `json:"ruleset_version,omitempty"`
	// Hits lists every rule version that fired, active and shadow.
	Hits []Hit `json:"-"`
}

const recordColumns = `payment_id, merchant_id, decision, rules, card_token, coalesce(card_fingerprint, ''),
	coalesce(device_id, ''), coalesce(ip, ''),
	coalesce(email, ''), device_cards, ip_cards, amount_minor, currency, latency_us, created_at,
	score, coalesce(shadow_decision, ''), coalesce(ruleset_version, 0)`

func scanRecord(row pgx.Row) (Record, error) {
	var (
		r        Record
		minor    int64
		currency string
	)
	err := row.Scan(&r.PaymentID, &r.MerchantID, &r.Decision, &r.Rules, &r.CardToken, &r.CardFingerprint, &r.DeviceID, &r.IP,
		&r.Email, &r.DeviceCards, &r.IPCards, &minor, &currency, &r.LatencyUS, &r.CreatedAt,
		&r.Score, &r.ShadowDecision, &r.RulesetVersion)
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
	rows, err := s.pool.Query(ctx, `SELECT rule_id, version, mode FROM rule_hits WHERE payment_id = $1 ORDER BY rule_id`, paymentID)
	if err != nil {
		return Record{}, false, fmt.Errorf("load hits %s: %w", paymentID, err)
	}
	if r.Hits, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Hit]); err != nil {
		return Record{}, false, fmt.Errorf("load hits %s: %w", paymentID, err)
	}
	return r, true, nil
}

// SaveDecision stores r with its rule hits unless the payment already has a decision, and returns
// the one stored and whether it is r.
func (s *Store) SaveDecision(ctx context.Context, r Record) (Record, bool, error) {
	var (
		saved Record
		found bool
	)
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		saved, err = scanRecord(tx.QueryRow(ctx, `
			INSERT INTO decisions (payment_id, merchant_id, decision, rules, card_token, card_fingerprint, device_id, ip,
			                       email, device_cards, ip_cards, amount_minor, currency, latency_us, score, shadow_decision, ruleset_version)
			VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), NULLIF($8, ''), NULLIF($9, ''), $10, $11, $12, $13, $14, $15, NULLIF($16, ''), $17)
			ON CONFLICT (payment_id) DO NOTHING
			RETURNING `+recordColumns,
			r.PaymentID, r.MerchantID, r.Decision, r.Rules, r.CardToken, r.CardFingerprint, r.DeviceID, r.IP, r.Email,
			r.DeviceCards, r.IPCards, r.Amount.Minor, r.Amount.Currency.Code(), r.LatencyUS, r.Score, r.ShadowDecision, r.RulesetVersion))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("save decision %s: %w", r.PaymentID, err)
		}
		found = true
		saved.Hits = r.Hits
		for _, h := range r.Hits {
			if _, err = tx.Exec(ctx, `INSERT INTO rule_hits (payment_id, rule_id, version, mode) VALUES ($1, $2, $3, $4)`,
				r.PaymentID, h.RuleID, h.Version, h.Mode); err != nil {
				return fmt.Errorf("save hit %s v%d: %w", h.RuleID, h.Version, err)
			}
		}
		return nil
	})
	if err != nil {
		return Record{}, false, err
	}
	if !found {
		existing, _, loadErr := s.Decision(ctx, r.PaymentID)
		return existing, false, loadErr
	}
	return saved, true, nil
}

// HitsCursor is the position after a page of HitsAfter: a decision's created_at and payment id.
// The zero cursor starts from the oldest decision.
type HitsCursor struct {
	CreatedAt time.Time
	PaymentID uuid.UUID
}

// HitsAfter lists decisions after the cursor, oldest first, with the rule versions that fired on
// each: what the rule report joins with the labels. The payment id breaks ties, so decisions that
// share a created_at are never split across pages and lost.
func (s *Store) HitsAfter(ctx context.Context, after HitsCursor, limit int) ([]DecisionHits, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT d.payment_id, d.merchant_id, d.decision, coalesce(d.shadow_decision, ''), d.score, d.created_at,
		       coalesce(json_agg(json_build_object('rule_id', h.rule_id, 'version', h.version, 'mode', h.mode)
		                         ORDER BY h.rule_id) FILTER (WHERE h.rule_id IS NOT NULL), '[]')
		FROM decisions d LEFT JOIN rule_hits h ON h.payment_id = d.payment_id
		WHERE (d.created_at, d.payment_id) > ($1, $2)
		GROUP BY d.payment_id
		ORDER BY d.created_at, d.payment_id
		LIMIT $3`, after.CreatedAt, after.PaymentID, limit)
	if err != nil {
		return nil, fmt.Errorf("hits: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (DecisionHits, error) {
		var d DecisionHits
		err := row.Scan(&d.PaymentID, &d.MerchantID, &d.Decision, &d.ShadowDecision, &d.Score, &d.CreatedAt, &d.Hits)
		d.CreatedAt = d.CreatedAt.UTC()
		return d, err
	})
}

type DecisionHits struct {
	PaymentID      uuid.UUID `json:"payment_id"`
	MerchantID     string    `json:"merchant_id"`
	Decision       Decision  `json:"decision"`
	ShadowDecision Decision  `json:"shadow_decision,omitempty"`
	Score          int       `json:"score"`
	CreatedAt      time.Time `json:"created_at"`
	Hits           []Hit     `json:"hits"`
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
