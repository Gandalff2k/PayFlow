// Command invariants checks, after smoke, a load run or a chaos experiment, what must hold
// whatever failed during it (make invariants). It exits 1 when any check fails.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/invariants"
)

func main() {
	pg := flag.String("postgres", "postgres://payflow:payflow@localhost:15432", "Postgres server, without a database")
	bankSim := flag.String("bank-sim", "http://localhost:18089", "bank-sim base URL")
	stuck := flag.Duration("stuck-after", 2*time.Minute, "a payment unfinished this long after its last event is stuck")
	lag := flag.Duration("outbox-lag", 30*time.Second, "an outbox row unpublished this long has not been relayed")
	settle := flag.Duration("settle", 30*time.Second, "how long to wait for consumers to catch up before failing")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), *settle+time.Minute)
	ok, err := run(ctx, *pg, *bankSim, *stuck, *lag, *settle)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "invariants:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func run(ctx context.Context, server, bankSim string, stuck, lag, settle time.Duration) (bool, error) {
	pools := map[string]*pgxpool.Pool{}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()
	for _, db := range []string{"payments", "ledger", "billing", "antifraud", "disputes", "settlement"} {
		// Two connections per database: the checker runs next to a loaded stack.
		p, err := pgxpool.New(ctx, strings.TrimRight(server, "/")+"/"+db+"?sslmode=disable&pool_max_conns=2")
		if err != nil {
			return false, fmt.Errorf("%s: %w", db, err)
		}
		pools[db] = p
	}
	outboxes := map[string]*pgxpool.Pool{}
	for name, p := range pools {
		if name != "ledger" { // the ledger publishes nothing
			outboxes[name] = p
		}
	}
	cfg := invariants.Config{
		Payments: pools["payments"], Ledger: pools["ledger"], Outboxes: outboxes, BankSim: bankSim,
		StuckAfter: stuck, OutboxLag: lag,
	}
	// Consumers (the ledger above all) may still be catching up when a run ends, so a failing
	// result is retried until settle runs out; only the last one is printed.
	deadline := time.Now().Add(settle)
	for {
		results, err := invariants.Run(ctx, cfg)
		if err != nil {
			return false, err
		}
		failed := 0
		for _, r := range results {
			if !r.OK() {
				failed++
			}
		}
		if failed == 0 || time.Now().After(deadline) {
			for _, r := range results {
				mark := "ok  "
				if !r.OK() {
					mark = "FAIL"
				}
				fmt.Printf("%s %-50s %d %s\n", mark, r.Check, r.Count, strings.Join(r.IDs, ", "))
			}
			return failed == 0, nil
		}
		time.Sleep(2 * time.Second)
	}
}
