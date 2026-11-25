package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Outcome int

const (
	// Acquired: first request with this key; the caller owns it and must Complete it.
	Acquired Outcome = iota
	// Replay: the key is done; return the stored response.
	Replay
	// InProgress: another request holds the key and its lease has not expired.
	InProgress
	// Mismatch: the key was used with a different request.
	Mismatch
	// TakenOver: the previous holder's lease expired; the caller owns the key and must resume
	// the work for ResourceID from where it stopped.
	TakenOver
)

type Result struct {
	Outcome      Outcome
	ResourceID   uuid.UUID
	ResponseCode int
	ResponseBody []byte
}

type Store struct {
	Lease time.Duration
}

// Hash fingerprints a request. body must be the parsed request (a struct), so key order and
// whitespace in the client's JSON do not change the hash.
func Hash(method, path string, body any) ([]byte, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("hash request: %w", err)
	}
	h := sha256.New()
	h.Write([]byte(method + "\n" + path + "\n"))
	h.Write(b)
	return h.Sum(nil), nil
}

// Begin claims the key inside tx. Run it in the transaction that creates the resource, so the key
// and the resource appear together or not at all. A concurrent Begin for the same key waits on
// the unique index until this transaction ends.
func (s Store) Begin(ctx context.Context, tx pgx.Tx, merchantID, key string, hash []byte, resourceID uuid.UUID) (Result, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (merchant_id, key, request_hash, resource_id, state, locked_until)
		VALUES ($1, $2, $3, $4, 'in_progress', now() + $5 * interval '1 millisecond')
		ON CONFLICT DO NOTHING`,
		merchantID, key, hash, resourceID, s.Lease.Milliseconds())
	if err != nil {
		return Result{}, fmt.Errorf("claim idempotency key: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return Result{Outcome: Acquired, ResourceID: resourceID}, nil
	}

	var (
		storedHash []byte
		state      string
		locked     bool
		code       *int
		res        = Result{}
	)
	err = tx.QueryRow(ctx, `
		SELECT request_hash, resource_id, state, locked_until > now(), response_code, response_body
		FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`,
		merchantID, key).Scan(&storedHash, &res.ResourceID, &state, &locked, &code, &res.ResponseBody)
	if err != nil {
		return Result{}, fmt.Errorf("read idempotency key: %w", err)
	}
	switch {
	case !bytes.Equal(storedHash, hash):
		return Result{Outcome: Mismatch}, nil
	case state == "done":
		res.Outcome = Replay
		if code != nil {
			res.ResponseCode = *code
		}
		return res, nil
	case locked:
		return Result{Outcome: InProgress}, nil
	}

	tag, err = tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET locked_until = now() + $3 * interval '1 millisecond', updated_at = now()
		WHERE merchant_id = $1 AND key = $2 AND state = 'in_progress' AND locked_until <= now()`,
		merchantID, key, s.Lease.Milliseconds())
	if err != nil {
		return Result{}, fmt.Errorf("take over idempotency key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return Result{Outcome: InProgress}, nil
	}
	res.Outcome = TakenOver
	return res, nil
}

var ErrNotHeld = errors.New("idempotency key not found")

// Complete stores the response; run it in the transaction that records the final state.
func (s Store) Complete(ctx context.Context, tx pgx.Tx, merchantID, key string, code int, body []byte) error {
	tag, err := tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET state = 'done', response_code = $3, response_body = $4, updated_at = now()
		WHERE merchant_id = $1 AND key = $2`,
		merchantID, key, code, body)
	if err != nil {
		return fmt.Errorf("complete idempotency key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrNotHeld, key)
	}
	return nil
}
