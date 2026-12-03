//go:build integration

package vault_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/internal/vault"
	"github.com/Gandalff2k/PayFlow/migrations"
)

var pg *testinfra.Postgres

func TestMain(m *testing.M) {
	var err error
	if pg, err = testinfra.StartPostgres(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	pg.Stop()
	os.Exit(code)
}

const callerKey = "payments-test-key"

func start(t *testing.T) (*httptest.Server, *pgxpool.Pool) {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Vault())
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	keys, err := keyring.Parse("k1:"+key, "k1")
	if err != nil {
		t.Fatal(err)
	}
	fp, err := vault.ParseFingerprintKey(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	callers, err := vault.ParseCallers("payments:" + callerKey)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	vault.NewHTTPHandler(vault.NewService(vault.NewStore(pool), keys, fp), callers, slog.New(slog.DiscardHandler), prometheus.NewRegistry()).Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, pool
}

func call(t *testing.T, method, url, auth, body string, out any) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", "Bearer "+auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode
}

const pan = "4242424242424242"

func tokenize(t *testing.T, srv *httptest.Server) vault.CardInfo {
	t.Helper()
	var info vault.CardInfo
	if code := call(t, "POST", srv.URL+"/v1/cards", "", `{"pan":"`+pan+`","exp_month":12,"exp_year":2030}`, &info); code != http.StatusCreated {
		t.Fatalf("tokenize: %d", code)
	}
	return info
}

func TestTokenizeAndDetokenize(t *testing.T) {
	srv, _ := start(t)
	info := tokenize(t, srv)
	if !strings.HasPrefix(info.Token, "card_") || info.Last4 != "4242" || info.Brand != "visa" {
		t.Fatalf("info = %+v", info)
	}
	var card vault.Detokenized
	if code := call(t, "POST", srv.URL+"/v1/cards/"+info.Token+"/detokenize", callerKey, "", &card); code != http.StatusOK {
		t.Fatalf("detokenize: %d", code)
	}
	if card.PAN != pan || card.ExpMonth != 12 || card.ExpYear != 2030 || card.Fingerprint == "" {
		t.Fatalf("card = %+v", card)
	}
}

func TestSamePANTwiceIsTwoTokensOneFingerprint(t *testing.T) {
	srv, _ := start(t)
	a, b := tokenize(t, srv), tokenize(t, srv)
	if a.Token == b.Token {
		t.Fatal("same token for two tokenizations")
	}
	var ca, cb vault.Detokenized
	call(t, "POST", srv.URL+"/v1/cards/"+a.Token+"/detokenize", callerKey, "", &ca)
	call(t, "POST", srv.URL+"/v1/cards/"+b.Token+"/detokenize", callerKey, "", &cb)
	if ca.Fingerprint != cb.Fingerprint {
		t.Fatal("fingerprints differ")
	}
}

func TestDetokenizeNeedsACallerKey(t *testing.T) {
	srv, _ := start(t)
	info := tokenize(t, srv)
	url := srv.URL + "/v1/cards/" + info.Token + "/detokenize"
	for name, key := range map[string]string{"no key": "", "wrong key": "guess"} {
		if code := call(t, "POST", url, key, "", nil); code != http.StatusUnauthorized {
			t.Errorf("%s: %d, want 401", name, code)
		}
	}
	if code := call(t, "POST", srv.URL+"/v1/cards/card_missing/detokenize", callerKey, "", nil); code != http.StatusNotFound {
		t.Errorf("unknown token: %d, want 404", code)
	}
}

func TestInvalidCardIsRejectedWithoutEchoingIt(t *testing.T) {
	srv, _ := start(t)
	req, _ := http.NewRequestWithContext(t.Context(), "POST", srv.URL+"/v1/cards", strings.NewReader(`{"pan":"4242424242424241","exp_month":12,"exp_year":2030}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	if resp.StatusCode != http.StatusUnprocessableEntity || strings.Contains(buf.String(), "4242424242424241") {
		t.Fatalf("%d %s", resp.StatusCode, buf.String())
	}
}

func TestTableHoldsNoPAN(t *testing.T) {
	srv, pool := start(t)
	tokenize(t, srv)
	var dump string
	if err := pool.QueryRow(t.Context(), `SELECT string_agg(row_to_json(c)::text, '') FROM cards c`).Scan(&dump); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(dump, pan) || strings.Contains(dump, pan[:12]) {
		t.Fatalf("cards table contains the PAN: %s", dump)
	}
}

// A row vault cannot decrypt (its key was dropped from VAULT_KEYS) is a 500, counted as an error
// for the caller, so a broken keyring shows on the dashboard instead of as silence.
func TestUndecryptableCardIsACountedError(t *testing.T) {
	srv, pool := start(t)
	info := tokenize(t, srv)
	other, err := keyring.Parse("k2:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{8}, 32)), "k2")
	if err != nil {
		t.Fatal(err)
	}
	fp, err := vault.ParseFingerprintKey(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	callers, err := vault.ParseCallers("payments:" + callerKey)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	mux := http.NewServeMux()
	vault.NewHTTPHandler(vault.NewService(vault.NewStore(pool), other, fp), callers, slog.New(slog.DiscardHandler), reg).Routes(mux)
	rotated := httptest.NewServer(mux)
	t.Cleanup(rotated.Close)

	if code := call(t, "POST", rotated.URL+"/v1/cards/"+info.Token+"/detokenize", callerKey, "", nil); code != http.StatusInternalServerError {
		t.Fatalf("detokenize: %d, want 500", code)
	}
	want := `
# HELP vault_detokenize_total Detokenize requests by caller and result.
# TYPE vault_detokenize_total counter
vault_detokenize_total{caller="payments",result="error"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "vault_detokenize_total"); err != nil {
		t.Fatal(err)
	}
}
