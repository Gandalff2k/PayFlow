//go:build integration

package vault_test

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/vault"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func keys(t *testing.T, spec string, active string) *keyring.Keyring {
	t.Helper()
	k, err := keyring.Parse(spec, active)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestRekeyMovesEveryCardToTheActiveKey(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Vault())
	store := vault.NewStore(pool)
	fp, err := vault.ParseFingerprintKey(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	k1 := "k1:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	k2 := "k2:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	before := vault.NewService(store, keys(t, k1, "k1"), fp)
	rotated := vault.NewService(store, keys(t, k1+","+k2, "k2"), fp)
	log := slog.New(slog.DiscardHandler)

	pans := map[string]string{}
	tokenize := func(svc *vault.Service, i int) {
		pan := fmt.Sprintf("4242424242%06d", i)
		pan = pan[:15] + luhnDigit(pan[:15])
		info, fields, tokErr := svc.Tokenize(t.Context(), vault.NewCard{PAN: pan, ExpMonth: 12, ExpYear: 2031})
		if tokErr != nil || len(fields) > 0 {
			t.Errorf("tokenize: %v %v", tokErr, fields)
			return
		}
		pans[info.Token] = pan
	}
	for i := range 23 {
		tokenize(before, i)
	}

	// Tokenize goes on during the rekey, as it would with the rolled-out replicas serving.
	var wg sync.WaitGroup
	var mu sync.Mutex
	wg.Go(func() {
		for i := 100; i < 110; i++ {
			mu.Lock()
			tokenize(rotated, i)
			mu.Unlock()
		}
	})
	stats, err := rotated.Rekey(t.Context(), 5, log)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rekeyed != 23 || stats.Batches != 5 {
		t.Errorf("rekey: %+v, want 23 cards in 5 batches", stats)
	}

	counts, err := store.CardsByKey(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 1 || counts["k2"] != 33 {
		t.Errorf("cards by key: %v, want all 33 on k2", counts)
	}
	// The old key is removed: every card still opens.
	after := vault.NewService(store, keys(t, k2, "k2"), fp)
	for token, pan := range pans {
		card, found, detokErr := after.Detokenize(t.Context(), token)
		if detokErr != nil || !found || card.PAN != pan {
			t.Errorf("detokenize %s after the old key is gone: found %v, err %v", token, found, detokErr)
		}
	}

	again, err := after.Rekey(t.Context(), 5, log)
	if err != nil || again.Rekeyed != 0 {
		t.Errorf("second rekey: %+v %v, want nothing to do", again, err)
	}
}

func luhnDigit(body string) string {
	sum := 0
	for i := range len(body) {
		d := int(body[len(body)-1-i] - '0')
		if i%2 == 0 {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
	}
	return fmt.Sprint((10 - sum%10) % 10)
}
