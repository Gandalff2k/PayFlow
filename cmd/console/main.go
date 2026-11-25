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
				Payments: config.String("PAYMENTS_URL", "http://localhost:18081"),
				Ledger:   config.String("LEDGER_URL", "http://localhost:18083"),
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
