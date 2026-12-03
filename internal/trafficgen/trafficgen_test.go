package trafficgen

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
)

func TestLegitPoolIsStableForASeed(t *testing.T) {
	a, b := NewLegit(7), NewLegit(7)
	for range 50 {
		if pa, pb := a.Next(), b.Next(); !reflect.DeepEqual(pa, pb) {
			t.Fatalf("same seed, different traffic: %+v %+v", pa, pb)
		}
	}
	if reflect.DeepEqual(NewLegit(7).people, NewLegit(8).people) {
		t.Fatal("different seeds, same pool")
	}
	l := NewLegit(1)
	merchants := map[string]int{}
	offices := map[string]int{}
	for i := range 100 {
		merchants[l.Next().MerchantID]++
		offices[l.people[i].customer.IP]++
	}
	if merchants[MerchantShop] != 50 || merchants[MerchantShopNoFailov] != 50 {
		t.Fatalf("merchants alternate: %v", merchants)
	}
	if offices["192.0.2.1"] != officeSize {
		t.Fatalf("office ip shared by %d", offices["192.0.2.1"])
	}
	cards, broke := map[string]bool{}, 0
	for _, p := range l.people {
		if cards[p.card] {
			t.Fatalf("card %s shared by two customers", p.card)
		}
		cards[p.card] = true
		if !cardnum.Valid(p.card) || !strings.HasPrefix(p.card, cardnum.SimulatorPrefix) {
			t.Fatalf("card %s is not a simulator card", p.card)
		}
		if strings.HasPrefix(p.card, cardnum.SimulatorPrefix+outcomeInsufficientFunds) {
			broke++
		}
	}
	if broke != legitCustomers/brokeEvery {
		t.Fatalf("%d customers without funds, want %d", broke, legitCustomers/brokeEvery)
	}
}

func TestCardTestingBursts(t *testing.T) {
	c := NewCardTesting(1)
	cards, devices := map[string]bool{}, map[string]int{}
	for range 2 * cardsPerBurst {
		p := c.Next()
		if p.SavedCard || !cardnum.Valid(p.PAN) {
			t.Fatalf("card testing payment %+v", p)
		}
		cards[p.PAN] = true
		devices[p.Customer.DeviceID]++
	}
	if len(cards) != 2*cardsPerBurst {
		t.Fatalf("%d distinct cards, want every card new", len(cards))
	}
	if len(devices) != 2 || devices["dev_ct_0"] != cardsPerBurst {
		t.Fatalf("devices: %v", devices)
	}
}

func TestStolenCardsStayUnderTheVelocityLimitsAndReuseCards(t *testing.T) {
	s := NewStolenCards(1)
	perDevice := map[string]map[string]bool{}
	payments := 0
	for range stolenDevices * 8 {
		p := s.Next()
		payments++
		if !cardnum.Valid(p.PAN) || p.PAN[6:8] != outcomeStolen || p.SavedCard {
			t.Fatalf("payment %+v", p)
		}
		if perDevice[p.Customer.DeviceID] == nil {
			perDevice[p.Customer.DeviceID] = map[string]bool{}
		}
		perDevice[p.Customer.DeviceID][p.PAN] = true
	}
	if len(perDevice) != stolenDevices {
		t.Fatalf("%d devices, want %d", len(perDevice), stolenDevices)
	}
	for device, cards := range perDevice {
		// 8 payments per device, every 4th a card used before: 6 distinct cards.
		if len(cards) != 6 {
			t.Fatalf("%s used %d distinct cards in 8 payments, want 6", device, len(cards))
		}
	}
}

func TestClassify(t *testing.T) {
	cases := map[string]string{
		Classify("captured", false):   OutcomeCaptured,
		Classify("declined", true):    OutcomeDeclinedFraud,
		Classify("declined", false):   OutcomeDeclinedBank,
		Classify("processing", false): OutcomeProcessing,
		Classify("", false):           OutcomeError,
	}
	for got, want := range cases {
		if got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

func TestRunnerTokenizesSavedCardsOnce(t *testing.T) {
	var tokenized atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/cards", func(w http.ResponseWriter, _ *http.Request) {
		n := tokenized.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"token":"card_%d"}`, n)
	})
	var tokens []string
	var mu sync.Mutex
	mux.HandleFunc("POST /v1/payments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			CardToken string `json:"card_token"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		tokens = append(tokens, body.CardToken)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"status":"captured"}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	r := NewRunner(Config{PaymentsURLs: []string{srv.URL}, VaultURL: srv.URL, MaxInFlight: 1, Timeout: time.Second},
		nil, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	saved := Payment{MerchantID: MerchantShop, AmountMinor: 100, PAN: cardnum.SimulatorPAN("00", 1), SavedCard: true}
	typed := Payment{MerchantID: MerchantShop, AmountMinor: 100, PAN: cardnum.SimulatorPAN("00", 2)}
	for _, p := range []Payment{saved, saved, typed, typed} {
		if got := r.send(t.Context(), p, "legit", LabelLegit); got != OutcomeCaptured {
			t.Fatalf("outcome %s", got)
		}
	}
	if want := []string{"card_1", "card_1", "card_2", "card_3"}; !reflect.DeepEqual(tokens, want) {
		t.Fatalf("tokens %v, want %v", tokens, want)
	}
}

func TestSubscribersCardMix(t *testing.T) {
	a, b := NewSubscribers(7), NewSubscribers(7)
	kinds := map[string]int{}
	for range 2000 {
		p := a.Next()
		if q := b.Next(); q != p {
			t.Fatal("the same seed must give the same subscribers")
		}
		if !p.Subscribe || p.MerchantID != MerchantSubscriptions || p.AmountMinor != PlanAmountMinor {
			t.Fatalf("not a subscription: %+v", p)
		}
		kind, _, _ := strings.Cut(p.CustomerRef, "-")
		kinds[kind]++
	}
	for _, c := range subscriberCards {
		want := 2000 * c.percent / 100
		if got := kinds[c.kind]; got < want*7/10 || got > want*13/10 {
			t.Errorf("%s: %d, want about %d", c.kind, got, want)
		}
	}
}

// The customer on a 3DS challenge: a legit one reads the code and answers it, then the merchant
// confirms; a fraudster answers a made-up code (or leaves).
func TestRunnerAnswersChallenges(t *testing.T) {
	var (
		mu      sync.Mutex
		answers []string
	)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/cards", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"token":"card_1"}`))
	})
	mux.HandleFunc("POST /v1/payments", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"p1","status":"requires_action","next_action":{"challenge_id":"ch1"}}`))
	})
	mux.HandleFunc("GET /v1/test/acs/challenges/ch1/otp", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"otp":"123456"}`))
	})
	mux.HandleFunc("POST /acs/v1/challenges/ch1/answer", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ OTP string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		answers = append(answers, body.OTP)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"status":"done"}`))
	})
	mux.HandleFunc("POST /v1/payments/p1/confirm", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		last := answers[len(answers)-1]
		mu.Unlock()
		if last == "123456" {
			_, _ = w.Write([]byte(`{"id":"p1","status":"captured"}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"p1","status":"declined","decline":{"code":"authentication_failed"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	r := NewRunner(Config{PaymentsURLs: []string{srv.URL}, VaultURL: srv.URL, BankSimURL: srv.URL, MaxInFlight: 1, Timeout: time.Second, Seed: 1},
		nil, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	p := Payment{MerchantID: MerchantShop3DS, AmountMinor: 100, PAN: cardnum.SimulatorPAN("00", 1)}
	if got := r.send(t.Context(), p, "legit", LabelLegit); got != OutcomeCaptured {
		t.Fatalf("legit customer: %s", got)
	}
	outcomes := map[string]int{}
	for range 40 {
		outcomes[r.send(t.Context(), p, "card_testing", LabelFraud)]++
	}
	if outcomes[OutcomeDeclined3DS] == 0 || outcomes[OutcomeAbandoned] == 0 || outcomes[OutcomeCaptured] != 0 {
		t.Fatalf("fraudster outcomes %v", outcomes)
	}
}

func TestFraudRingSharesEmailsNotDevices(t *testing.T) {
	f := NewFraudRing(3)
	devices, cards, emails := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for range 100 {
		p := f.Next()
		devices[p.Customer.DeviceID], cards[p.PAN], emails[p.Customer.Email] = true, true, true
	}
	if len(devices) != 100 || len(cards) != 100 || len(emails) != ringEmails {
		t.Fatalf("devices %d, cards %d, emails %d", len(devices), len(cards), len(emails))
	}
}
