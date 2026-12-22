package money

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

var (
	ErrCurrencyMismatch = errors.New("currency mismatch")
	ErrOverflow         = errors.New("amount overflow")
	ErrUnknownCurrency  = errors.New("unknown currency")
)

// Currency is comparable with ==; the zero value means "not set".
type Currency struct {
	code string
}

var exponents = map[string]int{
	"USD": 2,
	"EUR": 2,
	"GBP": 2,
	"UAH": 2,
	"JPY": 0,
	"KWD": 3,
}

func ParseCurrency(code string) (Currency, error) {
	if _, ok := exponents[code]; !ok {
		return Currency{}, fmt.Errorf("%w: %q", ErrUnknownCurrency, code)
	}
	return Currency{code: code}, nil
}

// Currencies lists every supported currency, sorted by code.
func Currencies() []Currency {
	out := make([]Currency, 0, len(exponents))
	for code := range exponents {
		out = append(out, Currency{code: code})
	}
	slices.SortFunc(out, func(a, b Currency) int { return strings.Compare(a.code, b.code) })
	return out
}

func MustCurrency(code string) Currency {
	c, err := ParseCurrency(code)
	if err != nil {
		panic(err)
	}
	return c
}

var (
	USD = MustCurrency("USD")
	EUR = MustCurrency("EUR")
	JPY = MustCurrency("JPY")
	KWD = MustCurrency("KWD")
)

func (c Currency) Code() string   { return c.code }
func (c Currency) String() string { return c.code }
func (c Currency) IsZero() bool   { return c.code == "" }
func (c Currency) Exponent() int  { return exponents[c.code] }

func (c Currency) MarshalText() ([]byte, error) { return []byte(c.code), nil }

func (c *Currency) UnmarshalText(b []byte) error {
	parsed, err := ParseCurrency(string(b))
	if err != nil {
		return err
	}
	*c = parsed
	return nil
}

type Amount struct {
	Minor    int64    `json:"minor"`
	Currency Currency `json:"currency"`
}

func New(minor int64, c Currency) Amount { return Amount{Minor: minor, Currency: c} }

func Zero(c Currency) Amount { return Amount{Currency: c} }

func (a Amount) IsPositive() bool { return a.Minor > 0 }

func (a Amount) String() string { return fmt.Sprintf("%d %s", a.Minor, a.Currency.code) }

func (a Amount) Add(b Amount) (Amount, error) {
	if a.Currency != b.Currency {
		return Amount{}, fmt.Errorf("%w: %s and %s", ErrCurrencyMismatch, a.Currency, b.Currency)
	}
	sum, ok := addInt64(a.Minor, b.Minor)
	if !ok {
		return Amount{}, ErrOverflow
	}
	return Amount{Minor: sum, Currency: a.Currency}, nil
}

func (a Amount) Sub(b Amount) (Amount, error) {
	if b.Minor == math.MinInt64 {
		return Amount{}, ErrOverflow
	}
	return a.Add(Amount{Minor: -b.Minor, Currency: b.Currency})
}

func (a Amount) Cmp(b Amount) (int, error) {
	if a.Currency != b.Currency {
		return 0, fmt.Errorf("%w: %s and %s", ErrCurrencyMismatch, a.Currency, b.Currency)
	}
	switch {
	case a.Minor < b.Minor:
		return -1, nil
	case a.Minor > b.Minor:
		return 1, nil
	default:
		return 0, nil
	}
}

const bpsDenominator = 10_000

// Fee returns round_half_even(amount × bps / 10000) + fixedMinor in the amount's currency.
// Banker's rounding keeps the platform from systematically gaining half a minor unit on ties.
func Fee(amount Amount, bps, fixedMinor int64) (Amount, error) {
	if amount.Minor < 0 || bps < 0 || fixedMinor < 0 {
		return Amount{}, fmt.Errorf("fee: negative input (amount %d, bps %d, fixed %d)", amount.Minor, bps, fixedMinor)
	}
	if bps != 0 && amount.Minor > math.MaxInt64/bps {
		return Amount{}, ErrOverflow
	}
	product := amount.Minor * bps
	q, r := product/bpsDenominator, product%bpsDenominator
	if 2*r > bpsDenominator || (2*r == bpsDenominator && q%2 == 1) {
		q++
	}
	total, ok := addInt64(q, fixedMinor)
	if !ok {
		return Amount{}, ErrOverflow
	}
	return Amount{Minor: total, Currency: amount.Currency}, nil
}

func addInt64(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}
