package bank

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Endpoint struct {
	Name string
	URL  string
}

// ParseEndpoints reads "bank_a=http://…,bank_b=http://…"; the order is the default route.
func ParseEndpoints(spec string) ([]Endpoint, error) {
	var out []Endpoint
	for item := range strings.SplitSeq(spec, ",") {
		name, url, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok || name == "" || url == "" {
			return nil, fmt.Errorf("bank %q: want name=url", item)
		}
		if slices.ContainsFunc(out, func(e Endpoint) bool { return e.Name == name }) {
			return nil, fmt.Errorf("bank %s listed twice", name)
		}
		out = append(out, Endpoint{Name: name, URL: strings.TrimRight(url, "/")})
	}
	if len(out) == 0 {
		return nil, errors.New("no banks")
	}
	return out, nil
}

// Routes is the order in which banks are tried, per currency.
type Routes struct {
	Default    []string
	ByCurrency map[string][]string
}

// ParseRoutes reads "USD=bank_a,bank_b;EUR=bank_b"; a currency without a route uses every bank
// in endpoint order.
func ParseRoutes(spec string, banks []Endpoint) (Routes, error) {
	r := Routes{ByCurrency: map[string][]string{}}
	known := map[string]bool{}
	for _, b := range banks {
		r.Default = append(r.Default, b.Name)
		known[b.Name] = true
	}
	if strings.TrimSpace(spec) == "" {
		return r, nil
	}
	for item := range strings.SplitSeq(spec, ";") {
		currency, list, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok {
			return Routes{}, fmt.Errorf("route %q: want CUR=bank,bank", item)
		}
		cur, err := money.ParseCurrency(currency)
		if err != nil {
			return Routes{}, fmt.Errorf("route %q: %w", item, err)
		}
		var names []string
		for name := range strings.SplitSeq(list, ",") {
			name = strings.TrimSpace(name)
			if !known[name] {
				return Routes{}, fmt.Errorf("route %s: unknown bank %q", cur.Code(), name)
			}
			if slices.Contains(names, name) {
				return Routes{}, fmt.Errorf("route %s: bank %s listed twice", cur.Code(), name)
			}
			names = append(names, name)
		}
		r.ByCurrency[cur.Code()] = names
	}
	return r, nil
}

// Next is the first bank of the currency's route not in tried.
func (r Routes) Next(currency money.Currency, tried []string) (string, bool) {
	route, ok := r.ByCurrency[currency.Code()]
	if !ok {
		route = r.Default
	}
	for _, name := range route {
		if !slices.Contains(tried, name) {
			return name, true
		}
	}
	return "", false
}
