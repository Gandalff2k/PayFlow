package vault

import (
	"context"
	"fmt"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
)

type Service struct {
	store       *Store
	keys        *keyring.Keyring
	fingerprint Fingerprinter
	now         func() time.Time
}

func NewService(store *Store, keys *keyring.Keyring, fingerprint Fingerprinter) *Service {
	return &Service{store: store, keys: keys, fingerprint: fingerprint, now: time.Now}
}

// Tokenize returns a new token on every call, also for a PAN already stored: the fingerprint, not
// the token, says two tokens are one card.
func (s *Service) Tokenize(ctx context.Context, c NewCard) (CardInfo, map[string]string, error) {
	if fields := c.validate(s.now()); len(fields) > 0 {
		return CardInfo{}, fields, nil
	}
	token, err := newToken()
	if err != nil {
		return CardInfo{}, nil, err
	}
	keyID, nonce, ciphertext, err := s.keys.Seal(token, []byte(c.PAN))
	if err != nil {
		return CardInfo{}, nil, err
	}
	info := CardInfo{Token: token, Last4: c.PAN[len(c.PAN)-4:], Brand: Brand(c.PAN), ExpMonth: c.ExpMonth, ExpYear: c.ExpYear}
	err = s.store.insert(ctx, row{
		token: token, fingerprint: s.fingerprint.Of(c.PAN), keyID: keyID, nonce: nonce, ciphertext: ciphertext,
		last4: info.Last4, brand: info.Brand, expMonth: c.ExpMonth, expYear: c.ExpYear,
	})
	if err != nil {
		return CardInfo{}, nil, err
	}
	return info, nil, nil
}

func (s *Service) Detokenize(ctx context.Context, token string) (Detokenized, bool, error) {
	r, found, err := s.store.get(ctx, token)
	if err != nil || !found {
		return Detokenized{}, false, err
	}
	pan, err := s.keys.Open(r.keyID, token, r.nonce, r.ciphertext)
	if err != nil {
		return Detokenized{}, false, fmt.Errorf("card %s: %w", token, err)
	}
	return Detokenized{
		PAN: string(pan), ExpMonth: r.expMonth, ExpYear: r.expYear, Last4: r.last4, Brand: r.brand,
		Fingerprint: r.fingerprint,
	}, true, nil
}
