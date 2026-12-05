package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/trafficgen"
)

func main() {
	err := app.Run(context.Background(), app.Options{
		Name: "trafficgen",
		Init: func(_ context.Context, env app.Env) (app.Components, error) {
			urls, err1 := config.Required("PAYMENTS_URLS")
			vaultURL, err4 := config.Required("VAULT_URL")
			seed, err2 := strconv.ParseUint(config.String("TRAFFIC_SEED", "1"), 10, 64)
			inFlight, err3 := config.Int("TRAFFIC_MAX_IN_FLIGHT", 50)
			abandon, err5 := strconv.ParseFloat(config.String("TRAFFICGEN_3DS_ABANDON", "0.1"), 64)
			noReturn, err6 := strconv.ParseFloat(config.String("TRAFFICGEN_3DS_NO_RETURN", "0.05"), 64)
			if err := errors.Join(err1, err2, err3, err4, err5, err6); err != nil {
				return app.Components{}, fmt.Errorf("config: %w", err)
			}
			runner := trafficgen.NewRunner(trafficgen.Config{
				PaymentsURLs: strings.Split(urls, ","), VaultURL: vaultURL, BillingURL: config.String("BILLING_URL", ""),
				BankSimURL: config.String("BANKSIM_URL", ""), ThreeDSAbandon: abandon, ThreeDSNoReturn: noReturn,
				ThreeDSThink: 2 * time.Second, Seed: seed,
				MaxInFlight: inFlight, Timeout: 15 * time.Second,
			}, []trafficgen.Scenario{
				trafficgen.NewLegit(seed),
				trafficgen.NewCardTesting(seed),
				trafficgen.NewStolenCards(seed),
				trafficgen.NewSubscribers(seed),
				trafficgen.NewFraudRing(seed),
				// The same customers and fraudsters on a merchant that challenges every payment (the baseline for risk-based 3DS).
				trafficgen.NewOnMerchant(trafficgen.NewLegit(seed), "legit_3ds", trafficgen.MerchantShop3DS),
				trafficgen.NewOnMerchant(trafficgen.NewStolenCards(seed), "stolen_cards_3ds", trafficgen.MerchantShop3DS),
				trafficgen.NewOnMerchant(trafficgen.NewLegit(seed), "legit_risk", trafficgen.MerchantShopRisk),
				trafficgen.NewOnMerchant(trafficgen.NewStolenCards(seed), "stolen_cards_risk", trafficgen.MerchantShopRisk),
			}, env.Log, env.Registry)
			return app.Components{
				Workers: []app.Worker{{Name: "traffic", Run: runner.Run}},
				Routes:  runner.Routes,
			}, nil
		},
	})
	if err != nil {
		os.Exit(1)
	}
}
