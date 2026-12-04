package engine

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestIDOnlyTraversalEligibility(t *testing.T) {
	db := querySourceFixture(t, 2, 32)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{`MATCH (a)-[r:LINK]->(b) WHERE id(a) = $id RETURN id(r), id(b) ORDER BY id(b)`, true},
		{`MATCH (a)-[:LINK]->(b)-[:LINK]->(c) WHERE id(a) = 1 RETURN id(c)`, true},
		{`MATCH (a)-[:LINK]->(b) RETURN id(b)`, true},
		{`MATCH (a)-[:LINK]->(b)-[:LINK]->(c) RETURN id(c) ORDER BY id(c)`, true},
		{`MATCH (a)-[:LINK]->(b) WHERE a.missing IS NULL RETURN id(b)`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 RETURN b`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 RETURN b.body`, false},
		{`MATCH (a:Doc)-[:LINK]->(b) WHERE id(a) = 1 RETURN id(b)`, false},
		{`MATCH (a)-[:LINK]->(b {key:$key}) WHERE id(a) = 1 RETURN id(b)`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 RETURN id(b) ORDER BY b.body`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 RETURN DISTINCT id(b)`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 RETURN id(b) LIMIT 1`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 SET b.key = 2 RETURN id(b)`, false},
		{`MATCH (a)-[:LINK]->(b) WHERE id(a) = 1 WITH b RETURN id(b)`, false},
		{`MATCH p=(a)-[:LINK]->(b) WHERE id(a) = 1 RETURN id(b)`, false},
		{`MATCH (a)-[:LINK]->(a) WHERE id(a) = 1 RETURN id(a)`, false},
		{`MATCH (a)-[:LINK*1..2]->(b) WHERE id(a) = 1 RETURN id(b)`, false},
	} {
		plan, err := parseQuery(tc.query)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.query, err)
		}
		if got := plan.idOnlyTraversalEligible(tx); got != tc.want {
			t.Errorf("eligible=%v want=%v: %s", got, tc.want, tc.query)
		}
	}
}

func TestIDOnlyTraversalRetainsAdmissionAndPropertyFallback(t *testing.T) {
	db := querySourceFixture(t, 3, 1<<20)
	if err := db.Update(func(tx *Tx) error {
		for _, pair := range [][2]uint64{{1, 2}, {1, 2}, {2, 3}} {
			if _, err := tx.CreateEdge(pair[0], pair[1], "LINK", CreateEdgeOptions{Properties: map[string]any{"body": "edge"}}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	q := `MATCH (a)-[r:LINK]->(b)-[s:LINK]->(c) WHERE id(a) = $id RETURN id(r) AS r, id(s) AS s, id(c) AS c ORDER BY id(r), id(s)`
	params := map[string]any{"id": int64(1)}
	got, err := db.Query(q, params)
	if err != nil || len(got.Rows) != 2 {
		t.Fatalf("rows=%v err=%v", got.Rows, err)
	}
	write, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	want, err := write.Query(q, params)
	if e := write.Rollback(); err == nil {
		err = e
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("read=%v write=%v err=%v", got, want, err)
	}
	if _, err := db.QueryContext(t.Context(), q, params, QueryOptions{MaxBytes: 4096}); !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("omitted properties bypassed admission: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := db.QueryContext(ctx, q, params, QueryOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%v", err)
	}
	// A pooled budget must not leak the ID-only projection into a later query.
	full, err := db.Query(`MATCH (a)-[r:LINK]->(b) WHERE id(a) = 1 RETURN b.body AS body, r.body AS edge`, nil)
	if err != nil || len(full.Rows) != 2 || full.Rows[0]["body"] != strings.Repeat("x", 1<<20) || full.Rows[0]["edge"] != "edge" {
		t.Fatalf("property fallback rows=%d err=%v", len(full.Rows), err)
	}
}
