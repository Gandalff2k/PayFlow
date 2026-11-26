package main

import (
	"context"
	"os"

	"github.com/Gandalff2k/PayFlow/internal/merchantsim"
	"github.com/Gandalff2k/PayFlow/internal/platform/app"
)

func main() {
	err := app.Run(context.Background(), app.Options{
		Name: "merchant-sim",
		Init: func(context.Context, app.Env) (app.Components, error) {
			return app.Components{Routes: merchantsim.New().Routes}, nil
		},
	})
	if err != nil {
		os.Exit(1) // Run has already logged the error.
	}
}
