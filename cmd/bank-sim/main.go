package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/banksim"
	"github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
)

func main() {
	err := app.Run(context.Background(), app.Options{
		Name: "bank-sim",
		Init: func(_ context.Context, env app.Env) (app.Components, error) {
			latency, err := config.Duration("BANK_LATENCY", 150*time.Millisecond)
			if err != nil {
				return app.Components{}, err
			}
			slow, err := config.Duration("BANK_SLOW_DELAY", 10*time.Second)
			if err != nil {
				return app.Components{}, err
			}
			banks := strings.Split(config.String("BANK_NAMES", "bank_a,bank_b,bank_c"), ",")
			profiles, err := banksim.ParseProfiles(config.String("BANK_PROFILES", ""))
			if err != nil {
				return app.Components{}, err
			}
			chargebackDelay, err1 := config.Duration("CHARGEBACK_DELAY", 24*time.Hour)
			respondWithin, err2 := config.Duration("CHARGEBACK_RESPOND_WITHIN", 168*time.Hour)
			decisionDelay, err3 := config.Duration("DISPUTE_DECISION_DELAY", 72*time.Hour)
			period, err4 := config.Duration("SETTLEMENT_PERIOD", 24*time.Hour)
			fileDelay, err5 := config.Duration("FILE_DELAY", time.Hour)
			fees, err6 := banksim.ParseAcquirerFees(config.String("BANK_ACQUIRER_FEES", "bank_a=150;bank_b=120;bank_c=180"))
			paydayCycle, err7 := config.Duration("BANK_PAYDAY_CYCLE", 360*time.Hour)
			paydayJitter, err8 := config.Duration("BANK_PAYDAY_JITTER", 24*time.Hour)
			cooldown, err9 := config.Duration("BANK_COOLDOWN", 24*time.Hour)
			challengeTTL, err10 := config.Duration("ACS_CHALLENGE_TTL", 10*time.Minute)
			if err := errors.Join(err1, err2, err3, err4, err5, err6, err7, err8, err9, err10); err != nil {
				return app.Components{}, err
			}
			if period <= 0 || paydayCycle <= 0 {
				return app.Components{}, errors.New("SETTLEMENT_PERIOD and BANK_PAYDAY_CYCLE must be positive")
			}
			sim := banksim.New(banksim.Config{
				Banks: banks, Latency: latency, SlowDelay: slow, Profiles: profiles,
				ChargebackDelay: chargebackDelay, RespondWithin: respondWithin, DecisionDelay: decisionDelay,
				SettlementPeriod: period, FileDelay: fileDelay, AcquirerFees: fees,
				PaydayCycle: paydayCycle, PaydayJitter: paydayJitter, Cooldown: cooldown,
				ChallengeTTL: challengeTTL, ACSPublicURL: config.String("ACS_PUBLIC_URL", ""),
			}, env.Registry)
			return app.Components{Routes: sim.Routes}, nil
		},
	})
	if err != nil {
		os.Exit(1)
	}
}
