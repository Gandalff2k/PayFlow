package file

import (
	"errors"
	"io"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
)

const head = "f-1,bank_a,42,2026-12-01T10:00:00Z,2026-12-01T11:00:00Z\n" +
	"type,reference,item_ref,currency,gross_minor,fee_minor,net_minor,booked_at\n"

func readAll(t *testing.T, body string) (*Reader, [][]any, error) {
	t.Helper()
	r, err := NewReader(strings.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	var rows [][]any
	for r.Next() {
		v, err := r.Values()
		if err != nil {
			return r, rows, err
		}
		rows = append(rows, append([]any(nil), v...))
	}
	return r, rows, r.Err()
}

func TestHeaderLinesAndTotals(t *testing.T) {
	body := head +
		"capture,p1,p1,USD,1000,15,985,2026-12-01T10:00:01Z\n" +
		"refund,p1,rf1,USD,-300,0,-300,2026-12-01T10:30:00.5Z\n" +
		"capture,p2,p2,EUR,500,8,492,2026-12-01T10:40:00Z\n" +
		"total,,,EUR,500,8,492,\n" +
		"total,,,USD,700,15,685,\n"
	r, rows, err := readAll(t, body)
	if err != nil {
		t.Fatal(err)
	}
	h := r.Header()
	if h.FileID != "f-1" || h.Bank != "bank_a" || h.Period != 42 || h.PeriodEnd.Sub(h.PeriodStart).Hours() != 1 {
		t.Fatalf("header: %+v", h)
	}
	if len(rows) != 3 || r.Lines() != 3 {
		t.Fatalf("%d rows", len(rows))
	}
	if rows[1][1] != 2 || rows[1][4] != TypeRefund || rows[1][6] != "rf1" || rows[1][8] != int64(-300) {
		t.Fatalf("second row: %v", rows[1])
	}
	totals, err := r.Check()
	if err != nil || len(totals) != 2 || totals[0].Currency.Code() != "EUR" || totals[1].Net != 685 {
		t.Fatalf("totals %+v %v", totals, err)
	}
}

func TestMalformedRecords(t *testing.T) {
	for name, body := range map[string]string{
		"no header":        "type,reference\n",
		"wrong columns":    "f,bank_a,1,2026-12-01T10:00:00Z,2026-12-01T11:00:00Z\ntype,ref\n",
		"unknown type":     head + "payout,p,p,USD,1,0,1,2026-12-01T10:00:00Z\n",
		"bad currency":     head + "capture,p,p,XXX,1,0,1,2026-12-01T10:00:00Z\n",
		"bad amount":       head + "capture,p,p,USD,1.5,0,1,2026-12-01T10:00:00Z\n",
		"fee + net":        head + "capture,p,p,USD,100,1,98,2026-12-01T10:00:00Z\n",
		"short record":     head + "capture,p,p,USD,1,0,1\n",
		"no item_ref":      head + "capture,p,,USD,1,0,1,2026-12-01T10:00:00Z\n",
		"bad booked_at":    head + "capture,p,p,USD,1,0,1,yesterday\n",
		"two USD totals":   head + "total,,,USD,0,0,0,\ntotal,,,USD,0,0,0,\n",
		"unbalanced quote": head + "capture,\"p,p,USD,1,0,1,2026-12-01T10:00:00Z\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := readAll(t, body)
			if !errors.Is(err, ErrMalformed) {
				t.Fatalf("got %v, want ErrMalformed", err)
			}
		})
	}
}

func TestTotalsThatDoNotMatchTheLines(t *testing.T) {
	for name, body := range map[string]string{
		"wrong gross":      head + "capture,p,p,USD,100,1,99,2026-12-01T10:00:00Z\ntotal,,,USD,101,1,100,\n",
		"missing total":    head + "capture,p,p,USD,100,1,99,2026-12-01T10:00:00Z\n",
		"total, no lines":  head + "total,,,EUR,5,0,5,\n",
		"other currencies": head + "capture,p,p,USD,100,1,99,2026-12-01T10:00:00Z\ntotal,,,EUR,100,1,99,\n",
	} {
		t.Run(name, func(t *testing.T) {
			r, _, err := readAll(t, body)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Check(); !errors.Is(err, ErrTotalsMismatch) {
				t.Fatalf("got %v, want ErrTotalsMismatch", err)
			}
		})
	}
	r, _, _ := readAll(t, head)
	if totals, err := r.Check(); err != nil || len(totals) != 0 {
		t.Fatalf("an empty file has no totals: %v %v", totals, err)
	}
}

func TestABrokenDownloadIsNotAMalformedFile(t *testing.T) {
	for name, cause := range map[string]error{
		"connection reset":  syscall.ECONNRESET,
		"truncated stream":  io.ErrUnexpectedEOF,
		"deadline exceeded": syscall.ETIMEDOUT,
	} {
		t.Run(name, func(t *testing.T) {
			body := io.MultiReader(strings.NewReader(head+"capture,p,p,USD,100,1,99,2026-12-01T10:00:00Z\n"), iotest.ErrReader(cause))
			r, err := NewReader(body)
			if err != nil {
				t.Fatal(err)
			}
			for r.Next() {
			}
			_, err = r.Check()
			if !errors.Is(err, cause) || errors.Is(err, ErrMalformed) || errors.Is(err, ErrTotalsMismatch) {
				t.Fatalf("got %v, want %v and neither malformed nor a totals mismatch", err, cause)
			}
		})
	}
}
