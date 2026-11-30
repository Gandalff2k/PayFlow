// Package trafficgen sends labelled traffic to payments like a set of merchants would: legit
// customers and card-testing fraud. It knows which requests are fraud, so the outcome counters it
// keeps are the ground truth for antifraud's precision and recall.
package trafficgen

import (
	"fmt"
	"math/rand/v2"
)

const (
	LabelLegit = "legit"
	LabelFraud = "fraud"

	MerchantShop         = "m_shop"
	MerchantShopNoFailov = "m_shop_nofo"
)

type Customer struct {
	Email    string `json:"email,omitempty"`
	IP       string `json:"ip,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
}

type Payment struct {
	MerchantID  string
	AmountMinor int64
	CardToken   string
	Customer    Customer
}

// Scenario produces the next payment. Next is called from one goroutine at a time.
type Scenario interface {
	Name() string
	Label() string
	Next() Payment
}

type person struct {
	customer Customer
	card     string
}

// Legit is a fixed pool of customers, each with their own email, device and card. A few work in
// offices of 20 people behind one IP, which is what an IP velocity rule sees as many cards from
// one address. Requests alternate between a merchant with failover and one without, so both see
// the same traffic at the same time (H1).
type Legit struct {
	people []person
	rng    *rand.Rand
	turn   int
}

const (
	legitCustomers = 1000
	officeSize     = 20
	offices        = 3
	// Share of customers whose card has no money; their declines are the issuer's.
	brokeEvery = 20
)

func NewLegit(seed uint64) *Legit {
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // seeded on purpose: the same seed must give the same traffic
	people := make([]person, legitCustomers)
	for i := range people {
		ip := fmt.Sprintf("203.0.%d.%d", i/250, i%250+1)
		if i < offices*officeSize {
			ip = fmt.Sprintf("192.0.2.%d", i/officeSize+1)
		}
		card := fmt.Sprintf("tok_ok_c%04d_%04x", i, rng.Uint32()&0xffff)
		if i%brokeEvery == brokeEvery-1 {
			// A card of their own, like everyone else: one token shared by 50 people would look
			// like a stolen card used from 50 devices.
			card = fmt.Sprintf("tok_insufficient_funds_c%04d", i)
		}
		people[i] = person{
			customer: Customer{Email: fmt.Sprintf("customer%04d@example.com", i), IP: ip, DeviceID: fmt.Sprintf("dev_c%04d", i)},
			card:     card,
		}
	}
	return &Legit{people: people, rng: rng}
}

func (*Legit) Name() string  { return "legit" }
func (*Legit) Label() string { return LabelLegit }

func (l *Legit) Next() Payment {
	p := l.people[l.rng.IntN(len(l.people))]
	merchant := MerchantShop
	if l.turn%2 == 1 {
		merchant = MerchantShopNoFailov
	}
	l.turn++
	return Payment{MerchantID: merchant, AmountMinor: 500 + l.rng.Int64N(4500), CardToken: p.card, Customer: p.customer}
}

// CardTesting is the classic attack: a stolen list of cards tried in small amounts from one
// device and IP, then the same from a fresh device and IP. Most cards are dead; some work.
type CardTesting struct {
	rng   *rand.Rand
	burst int
	card  int
}

const (
	cardsPerBurst = 15
	// One in three tested cards is live.
	liveEvery = 3
)

func NewCardTesting(seed uint64) *CardTesting {
	return &CardTesting{rng: rand.New(rand.NewPCG(seed, 2))} //nolint:gosec // seeded on purpose, as in NewLegit
}

func (*CardTesting) Name() string  { return "card_testing" }
func (*CardTesting) Label() string { return LabelFraud }

func (c *CardTesting) Next() Payment {
	if c.card == cardsPerBurst {
		c.burst, c.card = c.burst+1, 0
	}
	card := fmt.Sprintf("tok_ct_%d_%d", c.burst, c.card)
	if c.card%liveEvery == 0 {
		card = fmt.Sprintf("tok_ok_ct_%d_%d", c.burst, c.card)
	}
	c.card++
	return Payment{
		MerchantID:  MerchantShop,
		AmountMinor: 100 + c.rng.Int64N(400),
		CardToken:   card,
		Customer: Customer{
			Email:    fmt.Sprintf("buyer%d@mailinator.example", c.burst),
			IP:       fmt.Sprintf("198.51.100.%d", c.burst%250+1),
			DeviceID: fmt.Sprintf("dev_ct_%d", c.burst),
		},
	}
}
