package vault

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
)

// Fingerprinter is keyed so that a fingerprint cannot be reversed by hashing the few candidate
// PANs left once the BIN and last 4 are known.
type Fingerprinter struct{ key []byte }

func ParseFingerprintKey(encoded string) (Fingerprinter, error) {
	raw, err := keyring.DecodeKey(encoded)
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
