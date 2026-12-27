package dalgo2cosmosdb

import (
	"encoding/json"
	"errors"
	"math"
	"testing"
)

func TestJSONAdmissionBoundaries(t *testing.T) {
	ctx := t.Context()
	op := &operation{parent: ctx, ctx: ctx, c: &Client{base: ctx}}
	for _, tc := range []struct {
		name  string
		value any
		limit int
		want  error
	}{
		{"array framing", []any{1}, 2, ErrLimit},
		{"object framing", map[string]any{"k": 1}, 4, ErrLimit},
		{"null", nil, 3, ErrLimit},
		{"number", int(10), 1, ErrLimit},
		{"invalid UTF-8", "\xff", 100, ErrRequest},
		{"nonfinite", math.Inf(1), 100, ErrRequest},
		{"too many elements", make([]any, 65537), 1000000, ErrLimit},
		{"exact fit", []any{int(1), nil}, 8, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := jsonAdmission{op: op, remaining: tc.limit}
			got, err := a.value(tc.value, 0)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			if err == nil {
				wire, e := json.Marshal(got)
				if e != nil || string(wire) != "[1,null]" || a.remaining != 0 || a.used != len(wire) {
					t.Errorf("wire %s, error %v, used %d, remaining %d", wire, e, a.used, a.remaining)
				}
			}
		})
	}
}
