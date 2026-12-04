package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/vault"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "rekey" {
		if err := rekey(context.Background(), os.Args[2:]); err != nil {
			os.Exit(1) // already logged
		}
		return
	}
	platform.Main(platform.Options{Name: "vault", Init: initVault}, migrations.Vault())
}

type settings struct {
	databaseURL string
	keys        *keyring.Keyring
	fingerprint vault.Fingerprinter
}

func loadSettings() (settings, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	keysSpec, err2 := config.Required("VAULT_KEYS")
	activeKey, err3 := config.Required("VAULT_ACTIVE_KEY")
	fingerprintKey, err4 := config.Required("VAULT_FINGERPRINT_KEY")
	if err := errors.Join(err1, err2, err3, err4); err != nil {
		return settings{}, fmt.Errorf("config: %w", err)
	}
	keys, err1 := keyring.Parse(keysSpec, activeKey)
	if err1 != nil {
		err1 = fmt.Errorf("VAULT_KEYS: %w", err1)
	}
	fingerprint, err2 := vault.ParseFingerprintKey(fingerprintKey)
	if err := errors.Join(err1, err2); err != nil {
		return settings{}, fmt.Errorf("config: %w", err)
	}
	return settings{databaseURL: databaseURL, keys: keys, fingerprint: fingerprint}, nil
}

func initVault(ctx context.Context, env platform.Env) (platform.Components, error) {
	s, err := loadSettings()
	if err != nil {
		return platform.Components{}, err
	}
	callersSpec, err := config.Required("VAULT_CALLERS")
	if err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	callers, err := vault.ParseCallers(callersSpec)
	if err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	pool, err := db.Connect(ctx, s.databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	store := vault.NewStore(pool)
	env.Registry.MustRegister(vault.NewCardsByKeyCollector(store, env.Log))
	svc := vault.NewService(store, s.keys, s.fingerprint)
	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Routes: vault.NewHTTPHandler(svc, callers, env.Log, env.Registry).Routes,
		Close:  pool.Close,
	}, nil
}

// rekey moves every card onto VAULT_ACTIVE_KEY: the middle step of a key rotation, run as a
// one-shot next to the serving replicas, like migrate.
func rekey(ctx context.Context, args []string) error {
	log, err := logging.New("vault", config.String("LOG_LEVEL", "info"), os.Stdout)
	if err != nil {
		return fmt.Errorf("logging: %w", err)
	}
	fs := flag.NewFlagSet("rekey", flag.ContinueOnError)
	batch := fs.Int("batch", 500, "cards per transaction")
	err = fs.Parse(args)
	if err == nil {
		err = runRekey(ctx, *batch, log)
	}
	if err != nil {
		log.Error("rekey failed", slog.Any("error", err))
	}
	return err
}

func runRekey(ctx context.Context, batch int, log *slog.Logger) error {
	s, err := loadSettings()
	if err != nil {
		return err
	}
	pool, err := db.Connect(ctx, s.databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := vault.NewStore(pool)
	stats, err := vault.NewService(store, s.keys, s.fingerprint).Rekey(ctx, batch, log)
	if err != nil {
		return err
	}
	left, err := store.CardsByKey(ctx)
	if err != nil {
		return err
	}
	log.InfoContext(ctx, "rekey done", slog.String("active_key", s.keys.Active()), slog.Int("rekeyed", stats.Rekeyed),
		slog.Int("batches", stats.Batches), slog.Any("cards_by_key", left))
	return nil
}
