// Package cardnum holds the card number arithmetic shared by vault, bank-sim and trafficgen.
package cardnum

import "fmt"

// SimulatorPrefix starts every simulator PAN; ISO/IEC 7812 leaves a leading 9 to national use and
// no known issuer uses this range.
const SimulatorPrefix = "999999"

// SimulatorPANLength: the prefix, two outcome digits, a seven-digit serial and the check digit.
const SimulatorPANLength = 16

// Valid reports whether s is 12 to 19 digits with a correct Luhn check digit.
func Valid(s string) bool {
	if len(s) < 12 || len(s) > 19 {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return luhnSum(s) == 0
}

// WithCheckDigit appends the Luhn check digit to a string of digits.
func WithCheckDigit(digits string) string {
	return digits + string(rune('0'+(10-luhnSum(digits+"0"))%10))
}

func luhnSum(s string) int {
	sum := 0
	for i := range len(s) {
		d := int(s[len(s)-1-i] - '0')
		if i%2 == 1 {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
	}
	return sum % 10
}

// SimulatorPAN builds a 16-digit simulator card: the prefix, a two-digit outcome code that
// bank-sim reads, a serial of up to seven digits and the check digit.
func SimulatorPAN(outcome string, serial int) string {
	return WithCheckDigit(fmt.Sprintf("%s%s%07d", SimulatorPrefix, outcome, serial%10_000_000))
}
