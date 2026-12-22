//go:build integration

package app_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/payments/app"
)

// BenchmarkLoad measures the load every write does, at stream lengths from a normal payment to far
// beyond any seen, without a snapshot and with one taken 2 events before the end.
//
//	go test -tags integration -run '^$' -bench BenchmarkLoad ./internal/payments/app/
func BenchmarkLoad(b *testing.B) {
	for _, events := range []int{10, 50, 200, 1000} {
		for _, every := range []int{0, events - 2} {
			b.Run(fmt.Sprintf("events=%d/snapshot=%v", events, every > 0), func(b *testing.B) {
				e := setup(b, 0)
				svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second, SnapshotEvery: every})
				id := longStream(b, e, svc, events)
				if every > 0 {
					if err := app.SnapshotNow(b.Context(), svc, id); err != nil {
						b.Fatal(err)
					}
					// Two more events after the snapshot, as a write would find them.
					appendInquiries(b, e, id, events, 2)
				}
				b.ResetTimer()
				for b.Loop() {
					if _, err := app.LoadForWrite(b.Context(), svc, id); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// longStream is a captured payment followed by inquiry events until the stream has n events:
// the only event a real payment can repeat without limit.
func longStream(b *testing.B, e env, svc *app.Service, n int) uuid.UUID {
	b.Helper()
	resp, err := svc.Charge(b.Context(), charge(uuid.NewString(), 1000, "tok_ok"))
	if err != nil {
		b.Fatal(err)
	}
	var id uuid.UUID
	var version int
	if err = e.pool.QueryRow(b.Context(), `SELECT id, version FROM payment_view ORDER BY created_at DESC LIMIT 1`).Scan(&id, &version); err != nil {
		b.Fatal(err, string(resp.Body))
	}
	appendInquiries(b, e, id, version, n-version)
	return id
}

func appendInquiries(b *testing.B, e env, id uuid.UUID, after, n int) {
	b.Helper()
	if n <= 0 {
		return
	}
	_, err := e.pool.Exec(b.Context(), `
		INSERT INTO events (stream_id, version, event_id, type, schema_version, payload, metadata)
		SELECT $1, $2 + g, gen_random_uuid(), 'InquiryInconclusive', 1,
		       jsonb_build_object('attempt_id', gen_random_uuid(), 'number', g, 'result', 'pending'), '{}'
		FROM generate_series(1, $3) g`, id, after, n)
	if err != nil {
		b.Fatal(err)
	}
}
