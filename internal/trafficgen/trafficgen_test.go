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
		if got := r.send(t.Context(), p); got != OutcomeCaptured {
			t.Fatalf("outcome %s", got)
		}
	}
	if want := []string{"card_1", "card_1", "card_2", "card_3"}; !reflect.DeepEqual(tokens, want) {
		t.Fatalf("tokens %v, want %v", tokens, want)
	}
}
