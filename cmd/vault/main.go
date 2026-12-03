package main

import (
	"context"
	"errors"
	"fmt"

	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/vault"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "vault", Init: initVault}, migrations.Vault())
}

func initVault(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	keysSpec, err2 := config.Required("VAULT_KEYS")
	activeKey, err3 := config.Required("VAULT_ACTIVE_KEY")
	fingerprintKey, err4 := config.Required("VAULT_FINGERPRINT_KEY")
	callersSpec, err5 := config.Required("VAULT_CALLERS")
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	keys, err1 := keyring.Parse(keysSpec, activeKey)
	if err1 != nil {
		err1 = fmt.Errorf("VAULT_KEYS: %w", err1)
	}
	fingerprint, err2 := vault.ParseFingerprintKey(fingerprintKey)
	callers, err3 := vault.ParseCallers(callersSpec)
	if err := errors.Join(err1, err2, err3); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	svc := vault.NewService(vault.NewStore(pool), keys, fingerprint)
	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Routes: vault.NewHTTPHandler(svc, callers, env.Log, env.Registry).Routes,
		Close:  pool.Close,
	}, nil
}
