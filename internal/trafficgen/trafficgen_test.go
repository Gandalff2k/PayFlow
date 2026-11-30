package trafficgen

import (
	"reflect"
	"strings"
	"testing"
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
		if strings.HasPrefix(p.card, "tok_insufficient_funds_") {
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
		cards[p.CardToken] = true
		devices[p.Customer.DeviceID]++
	}
	if len(cards) != 2*cardsPerBurst {
		t.Fatalf("%d distinct cards, want every card new", len(cards))
	}
	if len(devices) != 2 || devices["dev_ct_0"] != cardsPerBurst {
		t.Fatalf("devices: %v", devices)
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
