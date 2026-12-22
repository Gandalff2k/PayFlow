//go:build integration

package eventstore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/migrations"
)

var pg *testinfra.Postgres

func TestMain(m *testing.M) {
	var err error
	if pg, err = testinfra.StartPostgres(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	pg.Stop()
	os.Exit(code)
}

func TestConcurrentAppendOneWins(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Payments())
	ctx := t.Context()
	stream := uuid.New()
	created := []domain.Event{domain.PaymentCreated{PaymentID: stream, MerchantID: "m", Amount: money.New(100, money.USD), CardToken: "tok_ok"}}
	if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := eventstore.Append(ctx, tx, stream, 0, created, eventstore.Metadata{MerchantID: "m"})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const writers = 20
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := range writers {
		wg.Go(func() {
			errs <- db.InTx(ctx, pool, func(tx pgx.Tx) error {
				_, err := eventstore.Append(ctx, tx, stream, 1,
					[]domain.Event{domain.AttemptStarted{AttemptID: uuid.New(), Bank: fmt.Sprint("bank_", i)}},
					eventstore.Metadata{MerchantID: "m"})
				return err
			})
		})
	}
	wg.Wait()
	close(errs)

	wins, conflicts := 0, 0
	for err := range errs {
		switch {
		case err == nil:
			wins++
		case errors.Is(err, eventstore.ErrVersionConflict):
			conflicts++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if wins != 1 || conflicts != writers-1 {
		t.Fatalf("wins %d, conflicts %d", wins, conflicts)
	}

	records, err := eventstore.Load(ctx, pool, stream)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[1].Version != 2 || records[0].RecordedAt.IsZero() {
		t.Fatalf("stream: %+v", records)
	}
	if p := domain.Rebuild(eventstore.Events(records)); p.Attempt().Status != domain.AttemptStatusStarted {
		t.Fatalf("rebuilt: %+v", p)
	}
}
