// Package trafficgen sends labelled traffic to payments like a set of merchants would: legit
// customers and card-testing fraud. It knows which requests are fraud, so the outcome counters it
// keeps are the ground truth for antifraud's precision and recall.
package trafficgen

import (
	"fmt"
	"math/rand/v2"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
)

const (
	LabelLegit = "legit"
	LabelFraud = "fraud"

	MerchantShop          = "m_shop"
	MerchantShopNoFailov  = "m_shop_nofo"
	MerchantSubscriptions = "m_subs"
	// MerchantShop3DS challenges every customer-initiated payment (antifraud's 3DS policy).
	MerchantShop3DS = "m_shop_3ds"
	// MerchantShopRisk challenges only payments in the score's challenge band (H5).
	MerchantShopRisk = "m_shop_risk"
)

type Customer struct {
	Email    string `json:"email,omitempty"`
	IP       string `json:"ip,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
}

// Payment carries the card as the customer types it; the runner tokenizes it with vault, as a
// checkout page would. SavedCard reuses the token from the customer's first payment.
type Payment struct {
	MerchantID  string
	AmountMinor int64
	PAN         string
	SavedCard   bool
	Customer    Customer
	// Subscribe makes the runner sign the customer up to the merchant's plan (AmountMinor every
	// planMinutes) instead of paying once. CustomerRef is the merchant's name for the customer.
	Subscribe   bool
	CustomerRef string
}

// Simulator outcome codes (bank-sim reads the two digits after the prefix).
const (
	outcomeApproved          = "00"
	outcomeInsufficientFunds = "01"
	outcomeDoNotHonor        = "02"
	outcomeStolenCard        = "03"
	// Approved, then charged back as fraud.
	outcomeStolen   = "06"
	outcomePayday   = "08"
	outcomeCooldown = "09"
	// Card testing serials start here, so they never meet a legit customer's card.
	cardTestingSerials = 5_000_000
)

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
		serial := int(rng.Uint32()%(cardTestingSerials/legitCustomers))*legitCustomers + i
		card := cardnum.SimulatorPAN(outcomeApproved, serial)
		if i%brokeEvery == brokeEvery-1 {
			// A card of their own, like everyone else: one card shared by 50 people would look
			// like a stolen card used from 50 devices.
			card = cardnum.SimulatorPAN(outcomeInsufficientFunds, serial)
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
	return Payment{MerchantID: merchant, AmountMinor: 500 + l.rng.Int64N(4500), PAN: p.card, SavedCard: true, Customer: p.customer}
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
	// Every tested card is new and typed into the checkout, so each is tokenized on its own.
	serial := cardTestingSerials + (c.burst*cardsPerBurst+c.card)%cardTestingSerials
	card := cardnum.SimulatorPAN(outcomeDoNotHonor, serial)
	if c.card%liveEvery == 0 {
		card = cardnum.SimulatorPAN(outcomeApproved, serial)
	}
	c.card++
	return Payment{
		MerchantID:  MerchantShop,
		AmountMinor: 100 + c.rng.Int64N(400),
		PAN:         card,
		Customer: Customer{
			Email:    fmt.Sprintf("buyer%d@mailinator.example", c.burst),
			IP:       fmt.Sprintf("198.51.100.%d", c.burst%250+1),
			DeviceID: fmt.Sprintf("dev_ct_%d", c.burst),
		},
	}
}

// StolenCards is a fraudster who already has working stolen cards and spends them slowly: a few
// devices, each paying now and then, below the velocity limits, sometimes with a card it used
// before. Velocity rules cannot see it; the cards are charged back later (simulator outcome 06,
// a fraudulent chargeback), and once those disputes are lost antifraud blocks the card and the
// device. Its captured payments per minute should fall once the first chargebacks are lost.
type StolenCards struct {
	rng  *rand.Rand
	n    int
	used [stolenDevices][]string
}

const (
	stolenDevices = 20
	// Every 4th payment of a device reuses one of its cards.
	reuseEvery = 4
	// Serials of stolen cards start here: apart from legit customers and card testing.
	stolenSerials = 8_000_000
)

func NewStolenCards(seed uint64) *StolenCards {
	return &StolenCards{rng: rand.New(rand.NewPCG(seed, 3))} //nolint:gosec // seeded on purpose, as in NewLegit
}

func (*StolenCards) Name() string  { return "stolen_cards" }
func (*StolenCards) Label() string { return LabelFraud }

func (s *StolenCards) Next() Payment {
	device := s.n % stolenDevices
	round := s.n / stolenDevices
	s.n++
	var card string
	if used := s.used[device]; len(used) > 0 && round%reuseEvery == reuseEvery-1 {
		card = used[s.rng.IntN(len(used))]
	} else {
		card = cardnum.SimulatorPAN(outcomeStolen, stolenSerials+s.n)
		s.used[device] = append(s.used[device], card)
	}
	return Payment{
		MerchantID:  MerchantShop,
		AmountMinor: 2000 + s.rng.Int64N(18000),
		PAN:         card,
		Customer: Customer{
			Email:    fmt.Sprintf("thief%02d@example.net", device),
			IP:       fmt.Sprintf("100.64.0.%d", device+1),
			DeviceID: fmt.Sprintf("dev_st_%02d", device),
		},
	}
}

// Subscribers sign up to a monthly plan (2 minutes in compose time) with a card mix that makes
// renewals fail for different reasons: most cards always pay; payday cards pay only when their
// balance covers the plan; cooldown cards decline once and pay a day later; some cards never pay,
// some are hard declined. CustomerRef starts with the card kind, so billing's retry report can be
// read per kind.
type Subscribers struct {
	rng *rand.Rand
	n   int
}

const (
	subscriberSerials = 9_000_000
	PlanMinutes       = 2
	PlanAmountMinor   = 1500
)

var subscriberCards = []struct {
	kind, outcome string
	percent       int
}{
	{"good", outcomeApproved, 70},
	{"payday", outcomePayday, 15},
	{"cooldown", outcomeCooldown, 5},
	{"broke", outcomeInsufficientFunds, 5},
	{"hard", outcomeStolenCard, 5},
}

func NewSubscribers(seed uint64) *Subscribers {
	return &Subscribers{rng: rand.New(rand.NewPCG(seed, 4))} //nolint:gosec // seeded on purpose, as in NewLegit
}

func (*Subscribers) Name() string  { return "subscribers" }
func (*Subscribers) Label() string { return LabelLegit }

func (s *Subscribers) Next() Payment {
	s.n++
	roll := s.rng.IntN(100)
	kind, outcome := subscriberCards[0].kind, subscriberCards[0].outcome
	for _, c := range subscriberCards {
		if roll < c.percent {
			kind, outcome = c.kind, c.outcome
			break
		}
		roll -= c.percent
	}
	return Payment{
		MerchantID: MerchantSubscriptions, AmountMinor: PlanAmountMinor, Subscribe: true,
		PAN:         cardnum.SimulatorPAN(outcome, subscriberSerials+s.n),
		CustomerRef: fmt.Sprintf("%s-%d", kind, s.n),
	}
}

// OnMerchant replays a scenario's traffic against another merchant under its own name: the same
// seed gives the same customers and cards, so two merchants can be compared on equal traffic.
type OnMerchant struct {
	Scenario
	name     string
	merchant string
}

func NewOnMerchant(s Scenario, name, merchant string) *OnMerchant {
	return &OnMerchant{Scenario: s, name: name, merchant: merchant}
}

func (o *OnMerchant) Name() string { return o.name }

func (o *OnMerchant) Next() Payment {
	p := o.Scenario.Next()
	p.MerchantID = o.merchant
	return p
}

// FraudRing is a group of fraudsters sharing a few emails: every payment comes from a new device
// with a new stolen card (simulator outcome 06, charged back as fraud). The first ones go through
// and are charged back; the lost disputes block their card and device, which the ring never uses
// again, so the blocklist alone stops nothing more. What stays is the shared email, linking every
// later card and device to a blocked one.
type FraudRing struct {
	rng *rand.Rand
	n   int
}

const (
	ringEmails = 3
	// Serials of the ring's cards start here: apart from every other scenario.
	ringSerials = 7_000_000
)

func NewFraudRing(seed uint64) *FraudRing {
	return &FraudRing{rng: rand.New(rand.NewPCG(seed, 6))} //nolint:gosec // seeded on purpose, as in NewLegit
}

func (*FraudRing) Name() string  { return "fraud_ring" }
func (*FraudRing) Label() string { return LabelFraud }

func (f *FraudRing) Next() Payment {
	f.n++
	return Payment{
		MerchantID:  MerchantShop,
		AmountMinor: 3000 + f.rng.Int64N(12000),
		PAN:         cardnum.SimulatorPAN(outcomeStolen, ringSerials+f.n),
		Customer: Customer{
			Email:    fmt.Sprintf("ring%d@example.org", f.rng.IntN(ringEmails)),
			IP:       fmt.Sprintf("100.65.%d.%d", f.n/250%250, f.n%250+1),
			DeviceID: fmt.Sprintf("dev_ring_%d", f.n),
		},
	}
}
