package main

import (
	"context"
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
			sim := banksim.New(banksim.Config{Banks: banks, Latency: latency, SlowDelay: slow, Profiles: profiles}, env.Registry)
			return app.Components{Routes: sim.Routes}, nil
		},
	})
	if err != nil {
		os.Exit(1)
	}
}
