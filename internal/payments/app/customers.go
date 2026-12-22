package app

import (
	"context"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
)

// Customers seals the customer fields of a payment with a key per customer (subject) and erases a
// customer by deleting the subject's keys.
type Customers struct {
	master     *keyring.Keyring
	subjectKey []byte
}

func NewCustomers(master *keyring.Keyring, subjectKey []byte) *Customers {
	return &Customers{master: master, subjectKey: subjectKey}
}

// ephemeralCustomers is for services built without customer keys (tests): real sealing with keys
// that live as long as the process, shared by every service in it, as configured keys would be.
var ephemeralCustomers = sync.OnceValue(func() *Customers {
	master := make([]byte, 32)
	subject := make([]byte, 32)
	_, _ = rand.Read(master)
	_, _ = rand.Read(subject)
	k, err := keyring.Parse("ephemeral:"+base64.StdEncoding.EncodeToString(master), "ephemeral")
	if err != nil {
		panic(err)
	}
	return NewCustomers(k, subject)
})

// emailSubject hides the email but stays the same for every payment of the customer at one merchant.
func (c *Customers) emailSubject(merchantID, email string) string {
	m := hmac.New(sha256.New, c.subjectKey)
	m.Write([]byte(merchantID + ":" + strings.ToLower(strings.TrimSpace(email))))
	return "email:" + hex.EncodeToString(m.Sum(nil))
}

func paymentSubject(id uuid.UUID) string { return "payment:" + id.String() }

// seal encrypts the customer under its subject's live key, creating the key on the subject's
// first payment. nil for a payment without customer data.
func (c *Customers) seal(ctx context.Context, tx pgx.Tx, merchantID string, paymentID uuid.UUID, cust domain.Customer) (*domain.SealedCustomer, error) {
	if cust == (domain.Customer{}) {
		return nil, nil
	}
	subject := paymentSubject(paymentID)
	if cust.Email != "" {
		subject = c.emailSubject(merchantID, cust.Email)
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return nil, fmt.Errorf("subject key: %w", err)
	}
	newID, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("subject key id: %w", err)
	}
	masterID, wrapNonce, wrapped, err := c.master.Seal(newID.String(), raw)
	if err != nil {
		return nil, err
	}
	// Two first payments of one customer may race; the unique index keeps one key, and both
	// read it back.
	if _, err = tx.Exec(ctx, `
		INSERT INTO subject_keys (id, subject, merchant_id, master_key_id, nonce, wrapped_key)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (subject) WHERE erased_at IS NULL DO NOTHING`,
		newID, subject, merchantID, masterID, wrapNonce, wrapped); err != nil {
		return nil, fmt.Errorf("subject key: %w", err)
	}
	keyID, aead, err := c.liveKey(ctx, tx, subject)
	if err != nil {
		return nil, err
	}
	plain, err := json.Marshal(cust)
	if err != nil {
		return nil, fmt.Errorf("seal customer: %w", err)
	}
	nonce, ciphertext, err := keyring.Seal(aead, paymentID.String(), plain)
	if err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO subject_payments (key_id, payment_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		keyID, paymentID); err != nil {
		return nil, fmt.Errorf("subject payment: %w", err)
	}
	return &domain.SealedCustomer{KeyID: keyID, Nonce: nonce, Ciphertext: ciphertext}, nil
}

func (c *Customers) liveKey(ctx context.Context, q db.Querier, subject string) (uuid.UUID, cipher.AEAD, error) {
	var (
		id                uuid.UUID
		masterID          string
		nonce, wrappedKey []byte
	)
	err := q.QueryRow(ctx, `
		SELECT id, master_key_id, nonce, wrapped_key FROM subject_keys WHERE subject = $1 AND erased_at IS NULL`,
		subject).Scan(&id, &masterID, &nonce, &wrappedKey)
	if err != nil {
		return uuid.Nil, nil, fmt.Errorf("subject key: %w", err)
	}
	aead, err := c.unwrap(id, masterID, nonce, wrappedKey)
	return id, aead, err
}

func (c *Customers) unwrap(id uuid.UUID, masterID string, nonce, wrapped []byte) (cipher.AEAD, error) {
	raw, err := c.master.Open(masterID, id.String(), nonce, wrapped)
	if err != nil {
		return nil, fmt.Errorf("subject key %s: %w", id, err)
	}
	return keyring.NewAEAD(raw)
}

// open fills in the payment's customer; an erased key leaves it marked Erased.
func (c *Customers) open(ctx context.Context, q db.Querier, p *domain.Payment) error {
	sealed := p.CustomerSealed
	if sealed == nil {
		return nil
	}
	var (
		masterID          string
		nonce, wrappedKey []byte
	)
	err := q.QueryRow(ctx, `SELECT master_key_id, nonce, wrapped_key FROM subject_keys WHERE id = $1`, sealed.KeyID).
		Scan(&masterID, &nonce, &wrappedKey)
	if err != nil {
		return fmt.Errorf("subject key %s: %w", sealed.KeyID, err)
	}
	if wrappedKey == nil {
		p.Customer = domain.Customer{Erased: true}
		return nil
	}
	aead, err := c.unwrap(sealed.KeyID, masterID, nonce, wrappedKey)
	if err != nil {
		return err
	}
	plain, err := aead.Open(nil, sealed.Nonce, sealed.Ciphertext, []byte(p.ID.String()))
	if err != nil {
		return fmt.Errorf("customer of %s: %w", p.ID, err)
	}
	return json.Unmarshal(plain, &p.Customer)
}

type ErasureRequest struct {
	Email     string     `json:"email"`
	PaymentID *uuid.UUID `json:"payment_id"`
}

type ErasureJSON struct {
	ID         uuid.UUID         `json:"id"`
	MerchantID string            `json:"merchant_id"`
	Status     string            `json:"status"`
	Payments   int               `json:"payments"`
	Services   map[string]string `json:"services"`
	CreatedAt  time.Time         `json:"created_at"`
}

var errNoCustomer = errors.New("no customer data")

// Erase deletes the keys of the customer named by email or by one of its payments, and asks the
// services holding copies to delete them. Erasing a customer already erased returns that erasure.
func (s *Service) Erase(ctx context.Context, merchantID string, req ErasureRequest) (Response, error) {
	if (req.Email == "") == (req.PaymentID == nil) {
		return ErrorResponse(http.StatusBadRequest, "invalid_request", "give either email or payment_id", nil), nil
	}
	var out ErasureJSON
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		subject, err := s.erasureSubject(ctx, tx, merchantID, req)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			UPDATE subject_keys SET nonce = NULL, wrapped_key = NULL, erased_at = now()
			WHERE subject = $1 AND merchant_id = $2 AND erased_at IS NULL
			RETURNING id`, subject, merchantID)
		if err != nil {
			return fmt.Errorf("erase keys: %w", err)
		}
		keys, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return fmt.Errorf("erase keys: %w", err)
		}
		if len(keys) == 0 {
			out, err = s.latestErasure(ctx, tx, merchantID, subject)
			return err
		}
		rows, err = tx.Query(ctx, `SELECT payment_id FROM subject_payments WHERE key_id = ANY($1) ORDER BY payment_id`, keys)
		if err != nil {
			return fmt.Errorf("erased payments: %w", err)
		}
		payments, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return fmt.Errorf("erased payments: %w", err)
		}
		id, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("erasure id: %w", err)
		}
		var createdAt time.Time
		if err = tx.QueryRow(ctx, `
			INSERT INTO erasures (id, merchant_id, subject, payments) VALUES ($1, $2, $3, $4) RETURNING created_at`,
			id, merchantID, subject, len(payments)).Scan(&createdAt); err != nil {
			return fmt.Errorf("erasure: %w", err)
		}
		msg, err := contracts.Encode(contracts.Event{
			Topic: contracts.TopicCustomersEvents, Type: contracts.TypeCustomerErased, AggregateID: id, AggregateSeq: 1,
			OccurredAt: createdAt, Producer: "payments",
			Data: contracts.CustomerErased{ErasureID: id, MerchantID: merchantID, PaymentIDs: payments},
		})
		if err != nil {
			return err
		}
		out = erasureJSON(id, merchantID, len(payments), createdAt, nil)
		s.erasures.WithLabelValues("erased").Inc()
		return outbox.Write(ctx, tx, outbox.Message{Topic: msg.Topic, Key: msg.Key, Payload: msg.Payload, Headers: msg.Headers})
	})
	if errors.Is(err, errNoCustomer) {
		return ErrorResponse(http.StatusNotFound, "customer_not_found", "no customer data for this email or payment", nil), nil
	}
	if err != nil {
		return Response{}, err
	}
	return jsonResponse(http.StatusAccepted, out, "erasure_"+out.Status), nil
}

func (s *Service) erasureSubject(ctx context.Context, tx pgx.Tx, merchantID string, req ErasureRequest) (string, error) {
	if req.Email != "" {
		return s.cfg.Customers.emailSubject(merchantID, req.Email), nil
	}
	var subject string
	err := tx.QueryRow(ctx, `
		SELECT k.subject FROM subject_payments sp JOIN subject_keys k ON k.id = sp.key_id
		WHERE sp.payment_id = $1 AND k.merchant_id = $2`, *req.PaymentID, merchantID).Scan(&subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", errNoCustomer
	}
	if err != nil {
		return "", fmt.Errorf("erasure subject: %w", err)
	}
	return subject, nil
}

func (s *Service) latestErasure(ctx context.Context, q db.Querier, merchantID, subject string) (ErasureJSON, error) {
	var (
		id          uuid.UUID
		payments    int
		createdAt   time.Time
		antifraudAt *time.Time
	)
	err := q.QueryRow(ctx, `
		SELECT id, payments, created_at, antifraud_applied_at FROM erasures
		WHERE subject = $1 AND merchant_id = $2 ORDER BY created_at DESC LIMIT 1`, subject, merchantID).
		Scan(&id, &payments, &createdAt, &antifraudAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErasureJSON{}, errNoCustomer
	}
	if err != nil {
		return ErasureJSON{}, fmt.Errorf("erasure: %w", err)
	}
	return erasureJSON(id, merchantID, payments, createdAt, antifraudAt), nil
}

func (s *Service) GetErasure(ctx context.Context, merchantID string, id uuid.UUID) (ErasureJSON, bool, error) {
	var (
		payments    int
		createdAt   time.Time
		antifraudAt *time.Time
	)
	err := s.pool.QueryRow(ctx, `
		SELECT payments, created_at, antifraud_applied_at FROM erasures WHERE id = $1 AND merchant_id = $2`, id, merchantID).
		Scan(&payments, &createdAt, &antifraudAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErasureJSON{}, false, nil
	}
	if err != nil {
		return ErasureJSON{}, false, fmt.Errorf("erasure %s: %w", id, err)
	}
	return erasureJSON(id, merchantID, payments, createdAt, antifraudAt), true, nil
}

// ErasureApplied records a service's customer.erasure_applied; a redelivery changes nothing.
func (s *Service) ErasureApplied(ctx context.Context, e contracts.CustomerErasureApplied, at time.Time) error {
	if e.Service != "antifraud" {
		return nil
	}
	_, err := s.pool.Exec(ctx, `UPDATE erasures SET antifraud_applied_at = coalesce(antifraud_applied_at, $2) WHERE id = $1`,
		e.ErasureID, at)
	if err != nil {
		return fmt.Errorf("erasure %s applied: %w", e.ErasureID, err)
	}
	return nil
}

func erasureJSON(id uuid.UUID, merchantID string, payments int, createdAt time.Time, antifraudAt *time.Time) ErasureJSON {
	out := ErasureJSON{
		ID: id, MerchantID: merchantID, Status: "pending", Payments: payments, CreatedAt: createdAt.UTC(),
		Services: map[string]string{"payments": "done", "antifraud": "pending"},
	}
	if antifraudAt != nil {
		out.Status, out.Services["antifraud"] = "done", "done"
	}
	return out
}
