package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// Every type above version 1 has an upcaster from each older version.
func TestUpcasterChainComplete(t *testing.T) {
	for typ, current := range schemaVersions {
		for v := 1; v < current; v++ {
			if _, ok := upcasters[typ][v]; !ok {
				t.Errorf("%s: no upcaster from v%d", typ, v)
			}
		}
	}
}

// Golden files: testdata/upcast/<Type>.v<N>.json is a stored payload; upcasting v1 must give the
// next file, and every version must decode to the same event.
func TestUpcastGolden(t *testing.T) {
	for typ, current := range schemaVersions {
		var events []Event
		for v := 1; v <= current; v++ {
			payload, err := os.ReadFile(filepath.Join("testdata", "upcast", fmt.Sprintf("%s.v%d.json", typ, v)))
			if err != nil {
				t.Fatal(err)
			}
			if next, readErr := os.ReadFile(filepath.Join("testdata", "upcast", fmt.Sprintf("%s.v%d.json", typ, v+1))); readErr == nil {
				got, upErr := upcasters[typ][v](payload)
				if upErr != nil {
					t.Fatal(upErr)
				}
				if !jsonEqual(t, got, next) {
					t.Errorf("%s v%d upcast:\n got %s\nwant %s", typ, v, got, bytes.TrimSpace(next))
				}
			}
			e, _, err := Decode(typ, v, payload)
			if err != nil {
				t.Fatal(err)
			}
			events = append(events, e)
		}
		for i := 1; i < len(events); i++ {
			if !reflect.DeepEqual(events[i], events[0]) {
				t.Errorf("%s: v%d decodes to %#v, v1 to %#v", typ, i+1, events[i], events[0])
			}
		}
	}
}

func TestDecodeFutureVersion(t *testing.T) {
	_, _, err := Decode(RiskAssessed{}.EventType(), SchemaVersion(RiskAssessed{}.EventType())+1, []byte(`{}`))
	if !errors.Is(err, ErrFutureVersion) {
		t.Fatalf("got %v, want ErrFutureVersion", err)
	}
}

func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(x, y)
}
