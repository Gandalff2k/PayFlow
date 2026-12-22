package card_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
)

func TestPANNeverPrints(t *testing.T) {
	const pan = "4242424242424242"
	c := card.Card{PAN: pan, ExpMonth: 12, ExpYear: 2030, Last4: "4242"}
	var logged bytes.Buffer
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("x", slog.Any("card", c), slog.Any("pan", c.PAN))
	slog.New(slog.NewTextHandler(&logged, nil)).Info("x", slog.Any("card", c), "pan", c.PAN)
	asJSON, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	for name, out := range map[string]string{
		"%v": fmt.Sprintf("%v", c), "%+v": fmt.Sprintf("%+v", c), "%#v": fmt.Sprintf("%#v", c),
		"String": c.PAN.String(), "error": fmt.Errorf("charge %v", c).Error(),
		"slog": logged.String(), "json": string(asJSON),
	} {
		if strings.Contains(out, pan) || strings.Contains(out, pan[:12]) {
			t.Errorf("%s prints the PAN: %s", name, out)
		}
		if !strings.Contains(out, "****4242") {
			t.Errorf("%s lost the last 4: %s", name, out)
		}
	}
	if c.PAN.Reveal() != pan {
		t.Fatal("Reveal")
	}
}
