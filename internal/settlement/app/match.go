package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
)

var errEarlierFilePending = errors.New("an earlier period's file is not matched yet")

type discrepancy struct {
	fileID   string
	kind     string
	itemType string
	itemRef  string
	payment  *uuid.UUID
	currency string
	expected *int64
	actual   *int64
}

// match reconciles one ingested file and everything still open for its bank. Lines and book
// items carry across files: a pair is matched whenever both sides are there, and a side is
// reported missing only after its grace runs out. In order:
//  1. a line whose key (type, item_ref) already appeared earlier for the bank is a duplicate;
//  2. open lines and open book items with the same key pair up: same amount in the same currency
//     matched, otherwise both are an amount_mismatch; a pair that had a missing_* discrepancy
//     auto-resolves it;
//  3. lines from files at least one period older are missing_in_ledger;
//  4. book items pulled GracePeriods files ago or earlier are missing_in_bank.
//
// The bank's lock serializes matching per bank; the file's status makes a repeat a no-op.
func (s *Service) match(ctx context.Context, tx pgx.Tx, fx *afterCommit, f fileRow) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('match:' || $1, 0))`, f.bank); err != nil {
		return fmt.Errorf("lock bank %s: %w", f.bank, err)
	}
	var status string
	if err := tx.QueryRow(ctx, `SELECT status FROM files WHERE id = $1 FOR UPDATE`, f.id).Scan(&status); err != nil {
		return fmt.Errorf("lock file %s: %w", f.id, err)
	}
	if status != statusIngested {
		return nil
	}
	// Grace is counted in files, so files must be matched in period order: a later file matched
	// first would call items missing that an earlier file, still on its way, settles.
	var earlier int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM steps
		WHERE kind = $1 AND status = 'pending' AND split_part(key, '/', 1) = $2 AND split_part(key, '/', 2)::bigint < $3`,
		StepFetch, f.bank, f.period).Scan(&earlier); err != nil {
		return fmt.Errorf("earlier files of %s: %w", f.bank, err)
	}
	if earlier > 0 {
		return fmt.Errorf("%w: %d earlier file(s) of %s", errEarlierFilePending, earlier, f.bank)
	}

	var found []discrepancy
	dups, err := collect(ctx, tx, contracts.DiscrepancyDuplicateInBank, `
		UPDATE file_lines l SET match_status = 'duplicate', matched_in = $1
		WHERE l.file_id = $1 AND EXISTS (
			SELECT 1 FROM file_lines o
			WHERE o.bank = l.bank AND o.type = l.type AND o.item_ref = l.item_ref
			  AND (o.period, o.line_no) < (l.period, l.line_no))
		RETURNING l.file_id, l.type, l.item_ref, l.reference, l.currency, NULL::bigint, l.gross_minor`, f.id)
	if err != nil {
		return err
	}
	found = append(found, dups...)

	if _, err = tx.Exec(ctx, `
		CREATE TEMP TABLE pairs ON COMMIT DROP AS
		SELECT DISTINCT ON (l.file_id, l.line_no)
		       l.file_id, l.line_no, b.seq, l.type, l.item_ref, l.reference, l.currency,
		       b.amount_minor AS expected, l.gross_minor AS actual,
		       (l.gross_minor = b.amount_minor AND l.currency = b.currency) AS same
		FROM file_lines l
		JOIN book_items b ON b.bank = l.bank AND b.kind = l.type AND b.external_ref = l.item_ref
		WHERE l.bank = $1 AND l.match_status IN ('unmatched', 'missing') AND b.match_status IN ('unmatched', 'missing')
		ORDER BY l.file_id, l.line_no, b.seq`, f.bank); err != nil {
		return fmt.Errorf("pair lines: %w", err)
	}
	if _, err = tx.Exec(ctx, `
		UPDATE file_lines l
		SET match_status = CASE WHEN p.same THEN 'matched' ELSE 'mismatch' END, matched_in = $1
		FROM pairs p WHERE l.file_id = p.file_id AND l.line_no = p.line_no`, f.id); err != nil {
		return fmt.Errorf("settle paired lines: %w", err)
	}
	if _, err = tx.Exec(ctx, `
		UPDATE book_items b
		SET match_status = CASE WHEN p.same THEN 'matched' ELSE 'mismatch' END
		FROM pairs p WHERE b.bank = $1 AND b.seq = p.seq`, f.bank); err != nil {
		return fmt.Errorf("settle paired book items: %w", err)
	}
	if _, err = tx.Exec(ctx, `
		UPDATE discrepancies d SET status = 'auto_resolved', resolved_at = now()
		FROM pairs p
		WHERE d.bank = $1 AND d.status = 'open' AND d.kind IN ('missing_in_bank', 'missing_in_ledger')
		  AND d.item_type = p.type AND d.item_ref = p.item_ref`, f.bank); err != nil {
		return fmt.Errorf("auto-resolve: %w", err)
	}
	mismatches, err := collect(ctx, tx, contracts.DiscrepancyAmountMismatch, `
		SELECT file_id, type, item_ref, reference, currency, expected, actual FROM pairs WHERE NOT same`)
	if err != nil {
		return err
	}
	found = append(found, mismatches...)
	var matched int
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM pairs WHERE same`).Scan(&matched); err != nil {
		return fmt.Errorf("count matched: %w", err)
	}

	inLedger, err := collect(ctx, tx, contracts.DiscrepancyMissingInLedger, `
		UPDATE file_lines SET match_status = 'missing'
		WHERE bank = $1 AND match_status = 'unmatched' AND period <= $2::bigint - 1
		RETURNING file_id, type, item_ref, reference, currency, NULL::bigint, gross_minor`, f.bank, f.period)
	if err != nil {
		return err
	}
	found = append(found, inLedger...)
	inBank, err := collect(ctx, tx, contracts.DiscrepancyMissingInBank, `
		UPDATE book_items SET match_status = 'missing'
		WHERE bank = $1 AND match_status = 'unmatched' AND pulled_period <= $2::bigint - $3::bigint
		RETURNING $4::text, kind, external_ref, coalesce(payment_id::text, ''), currency, amount_minor, NULL::bigint`,
		f.bank, f.period, s.cfg.GracePeriods, f.id)
	if err != nil {
		return err
	}
	found = append(found, inBank...)

	for _, d := range found {
		if err = s.raise(ctx, tx, f.bank, d); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE files SET status = $2, updated_at = now() WHERE id = $1`, f.id, statusMatched); err != nil {
		return fmt.Errorf("file matched: %w", err)
	}
	if err = insertStep(ctx, tx, StepBook, f.id); err != nil {
		return err
	}
	fx.add(func() {
		s.lines.WithLabelValues(f.bank, "matched").Add(float64(matched))
		lines := 0
		for _, d := range found {
			s.discrepancies.WithLabelValues(f.bank, d.kind).Inc()
			if d.kind != contracts.DiscrepancyMissingInBank {
				lines++
			}
		}
		s.lines.WithLabelValues(f.bank, "discrepancy").Add(float64(lines))
	})
	return nil
}

// collect runs a statement returning (file_id, type, item_ref, reference, currency, expected,
// actual) and turns each row into a discrepancy of the kind. reference is the payment id the
// bank sent, or the book item's payment id.
func collect(ctx context.Context, tx pgx.Tx, kind, sql string, args ...any) ([]discrepancy, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", kind, err)
	}
	defer rows.Close()
	var out []discrepancy
	for rows.Next() {
		d := discrepancy{kind: kind}
		var reference string
		if err := rows.Scan(&d.fileID, &d.itemType, &d.itemRef, &reference, &d.currency, &d.expected, &d.actual); err != nil {
			return nil, fmt.Errorf("%s: scan: %w", kind, err)
		}
		if id, err := uuid.Parse(reference); err == nil {
			d.payment = &id
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", kind, err)
	}
	return out, nil
}

func (s *Service) raise(ctx context.Context, tx pgx.Tx, bank string, d discrepancy) error {
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("discrepancy id: %w", err)
	}
	if _, err = tx.Exec(ctx, `
		INSERT INTO discrepancies (id, bank, file_id, kind, item_type, item_ref, payment_id, currency, expected_minor, actual_minor, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'open')`,
		id, bank, d.fileID, d.kind, d.itemType, d.itemRef, d.payment, d.currency, d.expected, d.actual); err != nil {
		return fmt.Errorf("insert discrepancy: %w", err)
	}
	s.log.ErrorContext(ctx, "settlement discrepancy", slog.String("kind", d.kind), slog.String("bank", bank),
		slog.String("file_id", d.fileID), slog.String("item_type", d.itemType), slog.String("item_ref", d.itemRef))
	return s.publish(ctx, tx, d.fileID, contracts.TypeDiscrepancyFound, id, "file:"+d.fileID, contracts.DiscrepancyFound{
		DiscrepancyID: id, FileID: d.fileID, Bank: bank, Kind: d.kind, ItemType: d.itemType, ItemRef: d.itemRef,
		PaymentID: d.payment, Currency: d.currency, ExpectedMinor: d.expected, ActualMinor: d.actual,
	})
}
