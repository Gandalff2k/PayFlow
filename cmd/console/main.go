package main

import (
	"context"
	"os"

	"github.com/Gandalff2k/PayFlow/internal/console"
	"github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
)

func main() {
	err := app.Run(context.Background(), app.Options{
		Name: "console",
		Init: func(context.Context, app.Env) (app.Components, error) {
			routes, err := console.Routes(console.Upstreams{
				"payments":     config.String("PAYMENTS_URL", "http://localhost:18081"),
				"ledger":       config.String("LEDGER_URL", "http://localhost:18083"),
				"billing":      config.String("BILLING_URL", "http://localhost:18085"),
				"webhooks":     config.String("WEBHOOKS_URL", "http://localhost:18087"),
				"bank-sim":     config.String("BANK_SIM_URL", "http://localhost:18089"),
				"merchant-sim": config.String("MERCHANT_SIM_URL", "http://localhost:18091"),
				"antifraud":    config.String("ANTIFRAUD_URL", "http://localhost:18092"),
				"trafficgen":   config.String("TRAFFICGEN_URL", "http://localhost:18094"),
				"vault":        config.String("VAULT_URL", "http://localhost:18095"),
				"disputes":     config.String("DISPUTES_URL", "http://localhost:18096"),
				"settlement":   config.String("SETTLEMENT_URL", "http://localhost:18098"),
			})
			if err != nil {
				return app.Components{}, err
			}
			return app.Components{Routes: routes}, nil
		},
	})
	if err != nil {
		os.Exit(1)
	}
}
