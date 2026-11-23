package main

import (
	"context"
	"os"

	"github.com/Gandalff2k/PayFlow/internal/platform/app"
)

func main() {
	if err := app.Run(context.Background(), app.Options{Name: "payments"}); err != nil {
		os.Exit(1) // Run has already logged the error.
	}
}
