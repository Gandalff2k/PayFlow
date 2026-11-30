package vault

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

type Keyring struct {
	active string
	aeads  map[string]cipher.AEAD
}

// ParseKeyring reads "id:base64,id:base64" (32-byte keys). The active key encrypts; every key
// decrypts, so rows written before a rotation stay readable.
func ParseKeyring(spec, active string) (*Keyring, error) {
	k := &Keyring{active: active, aeads: map[string]cipher.AEAD{}}
	for item := range strings.SplitSeq(spec, ",") {
		id, encoded, ok := strings.Cut(strings.TrimSpace(item), ":")
		if !ok || id == "" {
			return nil, errors.New("VAULT_KEYS: want id:base64,id:base64")
		}
		raw, err := key32(encoded)
		if err != nil {
			return nil, fmt.Errorf("VAULT_KEYS %s: %w", id, err)
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, fmt.Errorf("VAULT_KEYS %s: %w", id, err)
		}
		if k.aeads[id], err = cipher.NewGCM(block); err != nil {
			return nil, fmt.Errorf("VAULT_KEYS %s: %w", id, err)
		}
	}
	if _, ok := k.aeads[active]; !ok {
		return nil, fmt.Errorf("VAULT_ACTIVE_KEY %q is not in VAULT_KEYS", active)
	}
	return k, nil
}

func (k *Keyring) Seal(token string, plaintext []byte) (keyID string, nonce, ciphertext []byte, err error) {
	aead := k.aeads[k.active]
	nonce = make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", nil, nil, fmt.Errorf("nonce: %w", err)
	}
	return k.active, nonce, aead.Seal(nil, nonce, plaintext, []byte(token)), nil
}

func (k *Keyring) Open(keyID, token string, nonce, ciphertext []byte) ([]byte, error) {
	aead, ok := k.aeads[keyID]
	if !ok {
		return nil, fmt.Errorf("card %s: key %q is not configured", token, keyID)
	}
	plaintext, err := aead.Open(nil, nonce, ciphertext, []byte(token))
	if err != nil {
		return nil, fmt.Errorf("card %s: %w", token, err)
	}
	return plaintext, nil
}

// Fingerprinter is keyed so that a fingerprint cannot be reversed by hashing the few candidate
// PANs left once the BIN and last 4 are known.
type Fingerprinter struct{ key []byte }

func ParseFingerprintKey(encoded string) (Fingerprinter, error) {
	raw, err := key32(encoded)
	if err != nil {
		return Fingerprinter{}, fmt.Errorf("VAULT_FINGERPRINT_KEY: %w", err)
	}
	return Fingerprinter{key: raw}, nil
}

func (f Fingerprinter) Of(pan string) string {
	m := hmac.New(sha256.New, f.key)
	m.Write([]byte(pan))
	return hex.EncodeToString(m.Sum(nil))
}

func key32(encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("not base64")
	}
	if len(raw) != 32 {
		return nil, fmt.Errorf("want 32 bytes, got %d", len(raw))
	}
	return raw, nil
}

type caller struct {
	name string
	// secret is kept as its SHA-256 so every comparison runs over 32 bytes whatever the length
	// of the configured or presented key: ConstantTimeCompare returns early on unequal lengths.
	secret [sha256.Size]byte
}

// Callers are the services allowed to detokenize, each with its own secret.
type Callers []caller

// ParseCallers reads "name:secret,name:secret".
func ParseCallers(spec string) (Callers, error) {
	var out Callers
	for item := range strings.SplitSeq(spec, ",") {
		name, secret, ok := strings.Cut(strings.TrimSpace(item), ":")
		if !ok || name == "" || secret == "" {
			return nil, errors.New("VAULT_CALLERS: want name:secret,name:secret")
		}
		out = append(out, caller{name: name, secret: sha256.Sum256([]byte(secret))})
	}
	return out, nil
}

// Identify compares against every secret in constant time, so timing reveals neither which
// caller matched nor how much of a secret was right.
func (c Callers) Identify(secret string) (string, bool) {
	presented := sha256.Sum256([]byte(secret))
	found := ""
	for _, cl := range c {
		if subtle.ConstantTimeCompare(cl.secret[:], presented[:]) == 1 {
			found = cl.name
		}
	}
	return found, found != ""
}
