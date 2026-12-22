package webhooks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Endpoint struct {
	ID         uuid.UUID `json:"id"`
	MerchantID string    `json:"merchant_id"`
	URL        string    `json:"url"`
	Secret     string    `json:"secret,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

type Store struct {
	Pool *pgxpool.Pool
}

// CreateEndpoint returns the secret once; listings never include it.
func (s Store) CreateEndpoint(ctx context.Context, merchantID, url string) (Endpoint, error) {
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return Endpoint{}, fmt.Errorf("secret: %w", err)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Endpoint{}, fmt.Errorf("endpoint id: %w", err)
	}
	e := Endpoint{ID: id, MerchantID: merchantID, URL: url, Secret: "whsec_" + hex.EncodeToString(raw)}
	err = s.Pool.QueryRow(ctx, `
		INSERT INTO endpoints (id, merchant_id, url, secret) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		e.ID, e.MerchantID, e.URL, e.Secret).Scan(&e.CreatedAt)
	if err != nil {
		return Endpoint{}, fmt.Errorf("insert endpoint: %w", err)
	}
	e.CreatedAt = e.CreatedAt.UTC()
	return e, nil
}

func (s Store) ListEndpoints(ctx context.Context, merchantID string) ([]Endpoint, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, merchant_id, url, created_at FROM endpoints WHERE merchant_id = $1 ORDER BY id`, merchantID)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()
	out := []Endpoint{}
	for rows.Next() {
		var e Endpoint
		if err := rows.Scan(&e.ID, &e.MerchantID, &e.URL, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan endpoint: %w", err)
		}
		e.CreatedAt = e.CreatedAt.UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

type Attempt struct {
	Attempt    int       `json:"attempt"`
	HTTPStatus *int      `json:"http_status"`
	Error      *string   `json:"error"`
	DurationMS int       `json:"duration_ms"`
	At         time.Time `json:"at"`
}

type Delivery struct {
	ID            uuid.UUID `json:"id"`
	EndpointID    uuid.UUID `json:"endpoint_id"`
	EventID       uuid.UUID `json:"event_id"`
	EventType     string    `json:"event_type"`
	Status        string    `json:"status"`
	Attempts      []Attempt `json:"attempts"`
	NextAttemptAt time.Time `json:"next_attempt_at"`
	CreatedAt     time.Time `json:"created_at"`
}

func (s Store) ListDeliveries(ctx context.Context, merchantID string, limit int) ([]Delivery, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT d.id, d.endpoint_id, d.event_id, d.event_type, d.status, d.next_attempt_at, d.created_at,
		       coalesce(json_agg(json_build_object(
		           'attempt', a.attempt, 'http_status', a.http_status, 'error', a.error,
		           'duration_ms', a.duration_ms, 'at', a.at) ORDER BY a.attempt) FILTER (WHERE a.attempt IS NOT NULL), '[]')
		FROM deliveries d LEFT JOIN delivery_attempts a ON a.delivery_id = d.id
		WHERE d.merchant_id = $1
		GROUP BY d.id
		ORDER BY d.created_at DESC
		LIMIT $2`, merchantID, limit)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()
	out := []Delivery{}
	for rows.Next() {
		var d Delivery
		if err := rows.Scan(&d.ID, &d.EndpointID, &d.EventID, &d.EventType, &d.Status, &d.NextAttemptAt, &d.CreatedAt, &d.Attempts); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		d.NextAttemptAt, d.CreatedAt = d.NextAttemptAt.UTC(), d.CreatedAt.UTC()
		out = append(out, d)
	}
	return out, rows.Err()
}
