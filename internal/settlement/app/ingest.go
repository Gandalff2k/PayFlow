package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/settlement/clients"
	"github.com/Gandalff2k/PayFlow/internal/settlement/file"
)

const ledgerPage = 1000

// Kinds of ledger postings, in the words the bank's file uses for the same movement.
var bookKinds = map[string]string{
	"payment_captured": file.TypeCapture,
	"payment_refunded": file.TypeRefund,
	"dispute_debit":    file.TypeChargeback,
}

// fetch runs a period's file end to end: ingest, pull the bank's new book items, match. Each part
// is safe to repeat, so a step retried after any of them picks up where the data says.
func (s *Service) fetch(ctx context.Context, c claimed) error {
	bank, period, err := parseFetchKey(c.Key)
	if err != nil {
		return err
	}
	f, err := s.ingest(ctx, bank, period)
	if err != nil {
		return err
	}
	if f.status == statusRejected {
		return s.record(ctx, c, func(pgx.Tx, *afterCommit) (outcome, error) { return finished, nil })
	}
	if err = s.pullLedger(ctx, bank, period); err != nil {
		return err
	}
	start := time.Now()
	err = s.record(ctx, c, func(tx pgx.Tx, fx *afterCommit) (outcome, error) {
		return finished, s.match(ctx, tx, fx, f)
	})
	if err == nil {
		s.matchTime.WithLabelValues(bank).Observe(time.Since(start).Seconds())
	}
	return err
}

const (
	statusIngested = "ingested"
	statusMatched  = "matched"
	statusBooked   = "booked"
	statusRejected = "rejected"
)

type fileRow struct {
	id     string
	bank   string
	period int64
	status string
}

func loadFile(ctx context.Context, q db.Querier, bank string, period int64) (fileRow, bool, error) {
	f := fileRow{bank: bank, period: period}
	err := q.QueryRow(ctx, `SELECT id, status FROM files WHERE bank = $1 AND period = $2`, bank, period).Scan(&f.id, &f.status)
	if errors.Is(err, pgx.ErrNoRows) {
		return fileRow{}, false, nil
	}
	if err != nil {
		return fileRow{}, false, fmt.Errorf("load file %s/%d: %w", bank, period, err)
	}
	return f, true, nil
}

// ingest streams the file from the bank into file_lines with COPY. The file row, its lines and
// the totals check commit together; a file whose lines do not add up to its totals is kept only
// as a rejected row, so nothing of it is matched.
func (s *Service) ingest(ctx context.Context, bank string, period int64) (fileRow, error) {
	if f, found, err := loadFile(ctx, s.pool, bank, period); err != nil || found {
		return f, err
	}
	fctx, cancel := context.WithTimeout(ctx, s.cfg.FileTimeout)
	defer cancel()
	start := time.Now()
	body, err := s.bank.File(fctx, bank, period)
	if errors.Is(err, clients.ErrNotReady) {
		s.files.WithLabelValues(bank, "not_ready").Inc()
		return fileRow{}, err
	}
	if err != nil {
		s.files.WithLabelValues(bank, "error").Inc()
		return fileRow{}, err
	}
	defer func() { _ = body.Close() }()
	r, err := file.NewReader(body)
	if err != nil {
		s.files.WithLabelValues(bank, "error").Inc()
		return fileRow{}, err
	}
	h := r.Header()
	if h.Bank != bank || h.Period != period {
		s.files.WithLabelValues(bank, "error").Inc()
		return fileRow{}, fmt.Errorf("asked for %s/%d, got a file for %s/%d", bank, period, h.Bank, h.Period)
	}
	f := fileRow{id: h.FileID, bank: bank, period: period, status: statusIngested}

	conn, err := s.pool.Acquire(fctx)
	if err != nil {
		return fileRow{}, fmt.Errorf("acquire ingest: %w", err)
	}
	// Closed, not returned to the pool: after a small COPY, PgBouncer (1.26.2, transaction mode)
	// counts the server connection as busy for as long as this client stays connected. Reused, a
	// few of them filled its pool and a new replica could not start.
	drop := sync.OnceFunc(func() {
		_ = conn.Conn().Close(context.WithoutCancel(ctx))
		conn.Release()
	})
	tx, err := conn.Begin(fctx)
	if err != nil {
		drop()
		return fileRow{}, fmt.Errorf("begin ingest: %w", err)
	}
	// Ends the transaction and frees the connection before the pool is needed again.
	abort := func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		drop()
	}
	defer abort()
	_, err = tx.Exec(fctx, `INSERT INTO files (id, bank, period, period_start, period_end, status) VALUES ($1, $2, $3, $4, $5, $6)`,
		f.id, bank, period, h.PeriodStart, h.PeriodEnd, statusIngested)
	if db.IsUniqueViolation(err, "files_bank_period_key") || db.IsUniqueViolation(err, "files_pkey") {
		// Another replica ingested it while this one downloaded.
		abort()
		existing, _, lerr := loadFile(ctx, s.pool, bank, period)
		return existing, lerr
	}
	if err != nil {
		return fileRow{}, fmt.Errorf("insert file: %w", err)
	}
	_, copyErr := tx.CopyFrom(fctx, pgx.Identifier{"file_lines"}, file.Columns, r)
	totals, checkErr := r.Check()
	if copyErr != nil && r.Err() == nil {
		s.files.WithLabelValues(bank, "error").Inc()
		return fileRow{}, fmt.Errorf("copy lines: %w", copyErr)
	}
	if checkErr != nil && !errors.Is(checkErr, file.ErrMalformed) && !errors.Is(checkErr, file.ErrTotalsMismatch) {
		s.files.WithLabelValues(bank, "error").Inc()
		return fileRow{}, checkErr
	}
	if checkErr != nil {
		abort()
		return s.reject(ctx, f, h, checkErr)
	}
	raw, err := json.Marshal(totals)
	if err != nil {
		return fileRow{}, fmt.Errorf("encode totals: %w", err)
	}
	if _, err = tx.Exec(fctx, `UPDATE files SET lines = $2, totals = $3 WHERE id = $1`, f.id, r.Lines(), raw); err != nil {
		return fileRow{}, fmt.Errorf("file totals: %w", err)
	}
	if err = tx.Commit(fctx); err != nil {
		return fileRow{}, fmt.Errorf("commit ingest: %w", err)
	}
	s.files.WithLabelValues(bank, "ingested").Inc()
	s.ingestTime.WithLabelValues(bank).Observe(time.Since(start).Seconds())
	s.log.InfoContext(ctx, "settlement file ingested", slog.String("file_id", f.id), slog.String("bank", bank),
		slog.Int64("period", period), slog.Int("lines", r.Lines()), slog.Duration("took", time.Since(start)))
	return f, nil
}

// reject keeps a file that cannot be booked as a row with its reason. The bank builds the same
// file on every download, so asking again would fail the same way.
func (s *Service) reject(ctx context.Context, f fileRow, h file.Header, cause error) (fileRow, error) {
	reason := "malformed"
	if errors.Is(cause, file.ErrTotalsMismatch) {
		reason = "file_totals_mismatch"
		s.files.WithLabelValues(f.bank, "totals_mismatch").Inc()
	} else {
		s.files.WithLabelValues(f.bank, "error").Inc()
	}
	s.log.ErrorContext(ctx, "settlement file rejected", slog.String("file_id", f.id), slog.String("bank", f.bank),
		slog.Int64("period", f.period), slog.String("reason", reason), slog.Any("error", cause))
	_, err := s.pool.Exec(ctx, `
		INSERT INTO files (id, bank, period, period_start, period_end, status, reject_reason) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT DO NOTHING`, f.id, f.bank, f.period, h.PeriodStart, h.PeriodEnd, statusRejected, reason)
	if err != nil {
		return fileRow{}, fmt.Errorf("insert rejected file: %w", err)
	}
	f.status = statusRejected
	return f, nil
}

// pullLedger copies the bank's new receivable postings into book_items. The cursor only moves if
// nobody moved it since it was read; otherwise the page is dropped and read again.
func (s *Service) pullLedger(ctx context.Context, bank string, period int64) error {
	for {
		var after string
		if err := s.pool.QueryRow(ctx, `
			INSERT INTO ledger_cursors (bank) VALUES ($1)
			ON CONFLICT (bank) DO UPDATE SET bank = EXCLUDED.bank
			RETURNING after`, bank).Scan(&after); err != nil {
			return fmt.Errorf("ledger cursor %s: %w", bank, err)
		}
		cctx, cancel := s.callCtx(ctx)
		page, err := s.ledger.ReceivableItems(cctx, bank, after, ledgerPage)
		cancel()
		if err != nil {
			return err
		}
		err = db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
			var stored string
			if lockErr := tx.QueryRow(ctx, `SELECT after FROM ledger_cursors WHERE bank = $1 FOR UPDATE`, bank).Scan(&stored); lockErr != nil {
				return fmt.Errorf("lock ledger cursor: %w", lockErr)
			}
			if stored != after {
				return nil
			}
			// Grace counts from the newest file of the bank, so a file of an old period fetched by
			// hand does not age the items it pulls and raise missing_in_bank too soon.
			pulled := period
			if qErr := tx.QueryRow(ctx, `SELECT greatest($2::bigint, coalesce(max(period), $2::bigint)) FROM files WHERE bank = $1`,
				bank, period).Scan(&pulled); qErr != nil {
				return fmt.Errorf("newest file of %s: %w", bank, qErr)
			}
			batch := &pgx.Batch{}
			for _, it := range page.Items {
				kind, ok := bookKinds[it.Kind]
				if !ok {
					kind = it.Kind
				}
				batch.Queue(`
					INSERT INTO book_items (bank, seq, kind, ledger_kind, external_ref, payment_id, currency, amount_minor, created_at, pulled_period)
					VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT DO NOTHING`,
					bank, it.Seq, kind, it.Kind, it.ExternalRef, it.PaymentID, it.Currency, it.AmountMinor, it.CreatedAt, pulled)
			}
			batch.Queue(`UPDATE ledger_cursors SET after = $2 WHERE bank = $1`, bank, page.Next)
			if batchErr := tx.SendBatch(ctx, batch).Close(); batchErr != nil {
				return fmt.Errorf("insert book items: %w", batchErr)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if len(page.Items) < ledgerPage {
			return nil
		}
	}
}
