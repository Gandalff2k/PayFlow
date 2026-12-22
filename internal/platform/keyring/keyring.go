// Package keyring is AES-256-GCM with named master keys: the active key seals, every key opens,
// so data sealed before a rotation stays readable. Vault seals PANs with it, payments the keys of
// customer data.
package keyring

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

type Keyring struct {
	active string
	aeads  map[string]cipher.AEAD
}

// Parse reads "id:base64,id:base64" (32-byte keys) and the id of the active key.
func Parse(spec, active string) (*Keyring, error) {
	k := &Keyring{active: active, aeads: map[string]cipher.AEAD{}}
	for item := range strings.SplitSeq(spec, ",") {
		id, encoded, ok := strings.Cut(strings.TrimSpace(item), ":")
		if !ok || id == "" {
			return nil, errors.New("want id:base64,id:base64")
		}
		raw, err := DecodeKey(encoded)
		if err != nil {
			return nil, fmt.Errorf("key %s: %w", id, err)
		}
		if k.aeads[id], err = NewAEAD(raw); err != nil {
			return nil, fmt.Errorf("key %s: %w", id, err)
		}
	}
	if _, ok := k.aeads[active]; !ok {
		return nil, fmt.Errorf("active key %q is not in the keyring", active)
	}
	return k, nil
}

// Seal binds the ciphertext to ad (additional data): it opens only with the same ad, so a
// ciphertext copied to another row fails instead of revealing the wrong data.
func (k *Keyring) Seal(ad string, plaintext []byte) (keyID string, nonce, ciphertext []byte, err error) {
	nonce, ciphertext, err = Seal(k.aeads[k.active], ad, plaintext)
	return k.active, nonce, ciphertext, err
}

func (k *Keyring) Open(keyID, ad string, nonce, ciphertext []byte) ([]byte, error) {
	aead, ok := k.aeads[keyID]
	if !ok {
		return nil, fmt.Errorf("key %q is not configured", keyID)
	}
	return aead.Open(nil, nonce, ciphertext, []byte(ad))
}

func NewAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func Seal(aead cipher.AEAD, ad string, plaintext []byte) (nonce, ciphertext []byte, err error) {
	nonce = make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, fmt.Errorf("nonce: %w", err)
	}
	return nonce, aead.Seal(nil, nonce, plaintext, []byte(ad)), nil
}

// DecodeKey reads a base64 32-byte key.
func DecodeKey(encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("not base64")
	}
	if len(raw) != 32 {
		return nil, fmt.Errorf("want 32 bytes, got %d", len(raw))
	}
	return raw, nil
}

func (k *Keyring) Active() string { return k.active }
