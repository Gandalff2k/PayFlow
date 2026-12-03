package app

import (
	"context"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
)

// StateForTest is what a write sees (snapshot plus tail when snapshots are on) and what a full
// replay gives, with the customer left out of both: only Get opens it.
func StateForTest(ctx context.Context, s *Service, id uuid.UUID) (write, full domain.Payment, err error) {
	w, err := s.load(ctx, s.pool, id)
	if err != nil {
		return domain.Payment{}, domain.Payment{}, err
	}
	f, err := loadSnapshot(ctx, s.pool, id)
	if err != nil {
		return domain.Payment{}, domain.Payment{}, err
	}
	w.payment.Customer, f.payment.Customer = domain.Customer{}, domain.Customer{}
	return w.payment, f.payment, nil
}

// LoadForWrite is the load every write path does.
func LoadForWrite(ctx context.Context, s *Service, id uuid.UUID) (int, error) {
	snap, err := s.load(ctx, s.pool, id)
	return snap.payment.Version, err
}

// SnapshotNow stores the payment's current state as its snapshot.
func SnapshotNow(ctx context.Context, s *Service, id uuid.UUID) error {
	snap, err := loadSnapshot(ctx, s.pool, id)
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err = writeSnapshot(ctx, tx, snap); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
