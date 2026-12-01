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

	MerchantShop         = "m_shop"
	MerchantShopNoFailov = "m_shop_nofo"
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
}

// Simulator outcome codes (bank-sim reads the two digits after the prefix).
const (
	outcomeApproved          = "00"
	outcomeInsufficientFunds = "01"
	outcomeDoNotHonor        = "02"
	// Approved, then charged back as fraud.
	outcomeStolen = "06"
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
