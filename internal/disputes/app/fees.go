package app

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const DefaultFees = "USD:1500,EUR:1500,GBP:1500,UAH:60000,JPY:2000,KWD:5000"

// ParseFees reads "USD:1500,JPY:2000" (minor units). Every supported currency needs a fee, so a
// lost dispute never goes out with a fee nobody chose.
func ParseFees(spec string) (map[money.Currency]money.Amount, error) {
	out := map[money.Currency]money.Amount{}
	for item := range strings.SplitSeq(spec, ",") {
		code, minor, ok := strings.Cut(strings.TrimSpace(item), ":")
		cur, err := money.ParseCurrency(code)
		n, nerr := strconv.ParseInt(minor, 10, 64)
		if !ok || err != nil || nerr != nil || n < 0 {
			return nil, fmt.Errorf("dispute fee %q: want CUR:minor with a known currency and minor >= 0", item)
		}
		out[cur] = money.New(n, cur)
	}
	for _, c := range money.Currencies() {
		if _, ok := out[c]; !ok {
			return nil, fmt.Errorf("dispute fees: no fee for %s", c)
		}
	}
	return out, nil
}
