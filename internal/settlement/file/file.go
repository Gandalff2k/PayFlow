// Package file reads a bank's settlement file one record at a time. Reader is a
// pgx.CopyFromSource, so a file goes from the HTTP body into COPY without ever being held whole.
package file

import (
	"cmp"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	TypeCapture    = "capture"
	TypeRefund     = "refund"
	TypeChargeback = "chargeback"
	typeTotal      = "total"
)

var (
	ErrMalformed      = errors.New("malformed settlement file")
	ErrTotalsMismatch = errors.New("file_totals_mismatch")
)

var columns = []string{"type", "reference", "item_ref", "currency", "gross_minor", "fee_minor", "net_minor", "booked_at"}

type Header struct {
	FileID      string
	Bank        string
	Period      int64
	PeriodStart time.Time
	PeriodEnd   time.Time
}

type Total struct {
	Currency money.Currency `json:"currency"`
	Gross    int64          `json:"gross"`
	Fee      int64          `json:"fee"`
	Net      int64          `json:"net"`
}

// Reader yields the file's lines as COPY rows for file_lines. The totals records are kept aside
// and checked against the lines' own sums by Check once the lines are read.
type Reader struct {
	csv    *csv.Reader
	header Header
	lineNo int
	values []any
	err    error
	sums   map[money.Currency]*Total
	totals map[money.Currency]*Total
}

// Columns are the file_lines columns that Values fills, in order.
var Columns = []string{"file_id", "line_no", "bank", "period", "type", "reference", "item_ref", "currency", "gross_minor", "fee_minor", "net_minor", "booked_at"}

func NewReader(r io.Reader) (*Reader, error) {
	c := csv.NewReader(r)
	c.FieldsPerRecord = -1
	c.ReuseRecord = true
	first, err := c.Read()
	if err != nil || len(first) != 5 {
		return nil, fmt.Errorf("%w: header record: %w", ErrMalformed, err)
	}
	h := Header{FileID: first[0], Bank: first[1]}
	period, err1 := strconv.ParseInt(first[2], 10, 64)
	start, err2 := time.Parse(time.RFC3339, first[3])
	end, err3 := time.Parse(time.RFC3339, first[4])
	if joined := errors.Join(err1, err2, err3); joined != nil || h.FileID == "" || h.Bank == "" {
		return nil, fmt.Errorf("%w: header record: %w", ErrMalformed, joined)
	}
	h.Period, h.PeriodStart, h.PeriodEnd = period, start, end
	second, err := c.Read()
	if err != nil || !slices.Equal(second, columns) {
		return nil, fmt.Errorf("%w: column record %q: %w", ErrMalformed, second, err)
	}
	return &Reader{
		csv: c, header: h, values: make([]any, len(Columns)),
		sums: map[money.Currency]*Total{}, totals: map[money.Currency]*Total{},
	}, nil
}

func (r *Reader) Header() Header { return r.header }
func (r *Reader) Lines() int     { return r.lineNo }

func (r *Reader) Next() bool {
	for r.err == nil {
		rec, err := r.csv.Read()
		if errors.Is(err, io.EOF) {
			return false
		}
		if err != nil {
			// Only a parse error is the file's fault. A broken connection or a deadline mid-stream
			// is a failed download, which the caller retries instead of rejecting the file.
			if pe := (*csv.ParseError)(nil); errors.As(err, &pe) {
				r.err = fmt.Errorf("%w: %w", ErrMalformed, err)
			} else {
				r.err = fmt.Errorf("read settlement file: %w", err)
			}
			return false
		}
		if len(rec) != len(columns) {
			r.fail("record has %d fields", len(rec))
			return false
		}
		if rec[0] == typeTotal {
			r.addTotal(rec)
			continue
		}
		r.addLine(rec)
		return r.err == nil
	}
	return false
}

func (r *Reader) Values() ([]any, error) { return r.values, r.err }
func (r *Reader) Err() error             { return r.err }

func (r *Reader) fail(format string, args ...any) {
	r.err = fmt.Errorf("%w: line %d: %s", ErrMalformed, r.lineNo+1, fmt.Sprintf(format, args...))
}

func (r *Reader) addLine(rec []string) {
	switch rec[0] {
	case TypeCapture, TypeRefund, TypeChargeback:
	default:
		r.fail("unknown type %q", rec[0])
		return
	}
	cur, amounts, ok := r.parseAmounts(rec)
	if !ok {
		return
	}
	bookedAt, err := time.Parse(time.RFC3339Nano, rec[7])
	if err != nil || rec[2] == "" {
		r.fail("item_ref and booked_at are required")
		return
	}
	r.lineNo++
	sum := r.sum(r.sums, cur)
	sum.Gross += amounts[0]
	sum.Fee += amounts[1]
	sum.Net += amounts[2]
	h := r.header
	r.values[0], r.values[1], r.values[2], r.values[3] = h.FileID, r.lineNo, h.Bank, h.Period
	r.values[4], r.values[5], r.values[6], r.values[7] = rec[0], rec[1], rec[2], cur.Code()
	r.values[8], r.values[9], r.values[10], r.values[11] = amounts[0], amounts[1], amounts[2], bookedAt
}

func (r *Reader) addTotal(rec []string) {
	cur, amounts, ok := r.parseAmounts(rec)
	if !ok {
		return
	}
	if _, seen := r.totals[cur]; seen {
		r.fail("second total for %s", cur)
		return
	}
	r.totals[cur] = &Total{Currency: cur, Gross: amounts[0], Fee: amounts[1], Net: amounts[2]}
}

func (r *Reader) parseAmounts(rec []string) (money.Currency, [3]int64, bool) {
	var out [3]int64
	cur, err := money.ParseCurrency(rec[3])
	if err != nil {
		r.fail("currency %q", rec[3])
		return money.Currency{}, out, false
	}
	for i := range out {
		n, err := strconv.ParseInt(rec[4+i], 10, 64)
		if err != nil {
			r.fail("%s %q", columns[4+i], rec[4+i])
			return money.Currency{}, out, false
		}
		out[i] = n
	}
	if out[0] != out[1]+out[2] {
		r.fail("gross %d is not fee %d + net %d", out[0], out[1], out[2])
		return money.Currency{}, out, false
	}
	return cur, out, true
}

func (r *Reader) sum(m map[money.Currency]*Total, c money.Currency) *Total {
	t, ok := m[c]
	if !ok {
		t = &Total{Currency: c}
		m[c] = t
	}
	return t
}

// Check compares the lines' sums with the bank's total records, per currency, and returns the
// totals. Call it after Next returned false with no error.
func (r *Reader) Check() ([]Total, error) {
	if r.err != nil {
		return nil, r.err
	}
	currencies := map[money.Currency]bool{}
	for c := range r.sums {
		currencies[c] = true
	}
	for c := range r.totals {
		currencies[c] = true
	}
	out := make([]Total, 0, len(currencies))
	for c := range currencies {
		sum, total := r.sum(r.sums, c), r.sum(r.totals, c)
		if *sum != *total {
			return nil, fmt.Errorf("%w: %s lines sum to %d/%d/%d, totals say %d/%d/%d", ErrTotalsMismatch, c,
				sum.Gross, sum.Fee, sum.Net, total.Gross, total.Fee, total.Net)
		}
		out = append(out, *total)
	}
	slices.SortFunc(out, func(a, b Total) int { return cmp.Compare(a.Currency.Code(), b.Currency.Code()) })
	return out, nil
}
