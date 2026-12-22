package bank

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func TestRoutes(t *testing.T) {
	banks, err := ParseEndpoints("bank_a=http://a, bank_b=http://b/,bank_c=http://c")
	if err != nil {
		t.Fatal(err)
	}
	if banks[1].URL != "http://b" {
		t.Fatalf("trailing slash kept: %+v", banks)
	}
	r, err := ParseRoutes("EUR=bank_b,bank_a", banks)
	if err != nil {
		t.Fatal(err)
	}
	var usd []string
	for {
		next, ok := r.Next(money.USD, usd)
		if !ok {
			break
		}
		usd = append(usd, next)
	}
	if !slices.Equal(usd, []string{"bank_a", "bank_b", "bank_c"}) {
		t.Fatalf("default route: %v", usd)
	}
	if next, _ := r.Next(money.EUR, []string{"bank_b"}); next != "bank_a" {
		t.Fatalf("EUR after bank_b: %s", next)
	}
	if _, ok := r.Next(money.EUR, []string{"bank_b", "bank_a"}); ok {
		t.Fatal("EUR route has only two banks")
	}

	for _, bad := range []string{"EUR=bank_z", "EUR=bank_a,bank_a", "XXX=bank_a", "EUR"} {
		if _, err := ParseRoutes(bad, banks); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	for _, bad := range []string{"", "bank_a", "bank_a=http://a,bank_a=http://b"} {
		if _, err := ParseEndpoints(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func client(t *testing.T, url string, timeout time.Duration) *Client {
	t.Helper()
	return NewClients([]Endpoint{{Name: "bank_a", URL: url}}, timeout, prometheus.NewRegistry())["bank_a"]
}

func TestErrorSplit(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedURL := "http://" + ln.Addr().String()
	_ = ln.Close()
	if _, err := client(t, closedURL, time.Second).Charge(t.Context(), uuid.New(), uuid.New(), card.Card{PAN: "4242424242424242"}, money.New(1, money.USD), ""); !errors.Is(err, ErrNotSent) {
		t.Fatalf("refused connection: %v", err)
	}

	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(200 * time.Millisecond)
	}))
	defer slow.Close()
	if _, err := client(t, slow.URL, 50*time.Millisecond).Charge(t.Context(), uuid.New(), uuid.New(), card.Card{PAN: "4242424242424242"}, money.New(1, money.USD), ""); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("timeout: %v", err)
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer failing.Close()
	if _, err := client(t, failing.URL, time.Second).Charge(t.Context(), uuid.New(), uuid.New(), card.Card{PAN: "4242424242424242"}, money.New(1, money.USD), ""); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("5xx: %v", err)
	}

	missing := httptest.NewServer(http.NotFoundHandler())
	defer missing.Close()
	if r, err := client(t, missing.URL, time.Second).Inquire(t.Context(), uuid.New()); err != nil || r.Status != InquiryNotFound {
		t.Fatalf("inquiry 404: %+v %v", r, err)
	}
}
