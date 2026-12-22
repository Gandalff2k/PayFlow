package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestCorrelationIDFilledLaterAppearsInLogs(t *testing.T) {
	var buf bytes.Buffer
	log, err := New("svc", "info", &buf)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithCorrelation(context.Background())
	log.InfoContext(ctx, "before")
	SetCorrelationID(ctx, "pay-1")
	log.With("k", "v").InfoContext(ctx, "after")

	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	var before, after map[string]any
	if err := json.Unmarshal(lines[0], &before); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(lines[1], &after); err != nil {
		t.Fatal(err)
	}
	if _, ok := before["correlation_id"]; ok {
		t.Fatalf("empty slot must not log an id: %s", lines[0])
	}
	if after["correlation_id"] != "pay-1" || after["k"] != "v" {
		t.Fatalf("after: %s", lines[1])
	}
	SetCorrelationID(context.Background(), "ignored") // no slot: must not panic
}
