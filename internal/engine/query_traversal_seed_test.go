package engine

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
)

func TestDirectedTraversalSeedPreservesOrderedFixedPathRows(t *testing.T) {
	db, sourceID, first, second := traversalSeedFixture(t)
	defer db.Close()
	query := `MATCH (a)-[first:STEP]->(b)-[second:STEP]->(c) WHERE id(a) = $id RETURN id(first) AS first, id(second) AS second, c.name AS name ORDER BY first, second`
	want := []map[string]any{
		{"first": int64(first[0]), "second": int64(second[0]), "name": "z"},
		{"first": int64(first[0]), "second": int64(second[1]), "name": "a"},
		{"first": int64(first[1]), "second": int64(second[0]), "name": "z"},
		{"first": int64(first[1]), "second": int64(second[1]), "name": "a"},
	}
	params := map[string]any{"id": int64(sourceID)}

	read, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	optimized, err := read.Query(query, params)
	if rollbackErr := read.Rollback(); rollbackErr != nil && err == nil {
		err = rollbackErr
	}
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(optimized.Rows, want) {
		t.Fatalf("read-only rows = %#v, want %#v", optimized.Rows, want)
	}
	write, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	fallback, err := write.Query(query, params)
	if rollbackErr := write.Rollback(); rollbackErr != nil && err == nil {
		err = rollbackErr
	}
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fallback, optimized) {
		t.Fatalf("writable fallback = %#v, read-only seed = %#v", fallback, optimized)
	}
	budgeted, err := db.QueryContext(t.Context(), query, params, QueryOptions{MaxWork: 64})
	if err != nil || !reflect.DeepEqual(budgeted.Rows, want) {
		t.Fatalf("seeded budgeted rows = %#v, err=%v, want %#v", budgeted.Rows, err, want)
	}
	write, err = db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	_, err = write.QueryContext(t.Context(), query, params, QueryOptions{MaxWork: 64})
	if rollbackErr := write.Rollback(); rollbackErr != nil && err == nil {
		err = rollbackErr
	}
	if !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("writable fallback budget error = %v, want resource limit", err)
	}
}

func TestDirectedTraversalSeedPreservesIDValidationShortCircuit(t *testing.T) {
	empty, err := Open(":memory:", OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer empty.Close()
	query := `MATCH (a)-[:STEP]->(b) WHERE id(a) = $id RETURN id(b) AS id`
	for _, params := range []map[string]any{nil, {"id": "invalid"}} {
		result, err := empty.Query(query, params)
		if err != nil || len(result.Rows) != 0 {
			t.Fatalf("empty params=%#v rows=%#v err=%v", params, result.Rows, err)
		}
	}

	db, _, _, _ := traversalSeedFixture(t)
	defer db.Close()
	for _, params := range []map[string]any{nil, {"id": "invalid"}} {
		if _, err := db.Query(query, params); err == nil {
			t.Fatalf("full graph accepted params %#v", params)
		}
	}
}

func TestDirectedTraversalSeedBudgetsAndCancellation(t *testing.T) {
	db, sourceID, _, _ := traversalSeedFixture(t)
	defer db.Close()
	query := `MATCH (a)-[:STEP]->(b) WHERE id(a) = $id RETURN id(b) AS id`
	params := map[string]any{"id": int64(sourceID)}
	plan, err := parseQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	pattern, ok := plan.matchPatterns[0].(edgePattern)
	if !ok {
		t.Fatalf("first pattern = %T, want edge", plan.matchPatterns[0])
	}
	if err := db.View(func(tx *Tx) error {
		budget := newQueryBudget(t.Context(), QueryOptions{MaxBytes: 63})
		defer releaseQueryBudget(budget)
		_, _, err := plan.directedTraversalIDs(tx, plan.newRow(), pattern, params, budget)
		return err
	}); !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("byte limit error = %v, want resource limit", err)
	}
	if _, err := db.QueryContext(t.Context(), query, params, QueryOptions{MaxWork: 1}); !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("work limit error = %v, want resource limit", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := db.View(func(tx *Tx) error {
		budget := newQueryBudget(ctx, QueryOptions{})
		defer releaseQueryBudget(budget)
		_, _, err := plan.directedTraversalIDs(tx, plan.newRow(), pattern, params, budget)
		return err
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error = %v, want canceled", err)
	}
}

func TestDirectedTraversalSeedStopsLargeFanoutCollection(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "fanout"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var sourceID uint64
	if err := db.Update(func(tx *Tx) error {
		source, err := tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		sourceID = source.ID
		for range 128 {
			target, err := tx.CreateNode(CreateNodeOptions{})
			if err != nil {
				return err
			}
			if _, err := tx.CreateEdge(source.ID, target.ID, "STEP", CreateEdgeOptions{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	plan, err := parseQuery(`MATCH (a)-[:STEP]->(b) WHERE id(a) = $id RETURN id(b)`)
	if err != nil {
		t.Fatal(err)
	}
	pattern := plan.matchPatterns[0].(edgePattern)
	if err := db.View(func(tx *Tx) error {
		budget := newQueryBudget(t.Context(), QueryOptions{MaxWork: 1})
		defer releaseQueryBudget(budget)
		_, found, err := plan.directedTraversalIDs(tx, plan.newRow(), pattern, map[string]any{"id": int64(sourceID)}, budget)
		if !found || !errors.Is(err, ErrResourceLimit) {
			t.Fatalf("seed found=%v err=%v", found, err)
		}
		if budget.work != 1 || budget.bytes != 0 {
			t.Fatalf("collector work/bytes = %d/%d, want 1/0", budget.work, budget.bytes)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDirectedTraversalSeedExcludesDynamicAndInheritedShapes(t *testing.T) {
	db, sourceID, _, _ := traversalSeedFixture(t)
	defer db.Close()
	params := map[string]any{"id": int64(sourceID)}
	for _, query := range []string{
		`MATCH (a)-[:STEP]->(b) WHERE id(a) = $id + 0 RETURN id(b)`,
		`MATCH (a)-[:STEP]->(b) WHERE id(a) = $id OR id(b) = $id RETURN id(b)`,
		`MATCH (a)-[:STEP]->(b) MATCH (c) WHERE id(a) = $id RETURN id(b)`,
		`WITH $id AS wanted MATCH (a)-[:STEP]->(b) WHERE id(a) = wanted RETURN id(b)`,
	} {
		plan, err := parseQuery(query)
		if err != nil {
			t.Fatalf("parse %q: %v", query, err)
		}
		for plan.next != nil {
			plan = plan.next
		}
		if err := db.View(func(tx *Tx) error {
			budget := newQueryBudget(t.Context(), QueryOptions{})
			defer releaseQueryBudget(budget)
			_, found, err := plan.directedTraversalAnchor(tx, params, budget)
			if err != nil {
				return err
			}
			if found {
				t.Fatalf("ineligible query seeded: %q", query)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func traversalSeedFixture(t *testing.T) (*DB, uint64, []uint64, []uint64) {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "graph"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	var sourceID uint64
	first := make([]uint64, 0, 2)
	second := make([]uint64, 0, 2)
	if err := db.Update(func(tx *Tx) error {
		source, err := tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		sourceID = source.ID
		middle, err := tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		z, err := tx.CreateNode(CreateNodeOptions{Properties: map[string]any{"name": "z"}})
		if err != nil {
			return err
		}
		a, err := tx.CreateNode(CreateNodeOptions{Properties: map[string]any{"name": "a"}})
		if err != nil {
			return err
		}
		other, err := tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		for range 40 {
			if _, err := tx.CreateEdge(other.ID, z.ID, "STEP", CreateEdgeOptions{}); err != nil {
				return err
			}
		}
		if _, err := tx.CreateEdge(other.ID, z.ID, "STEP", CreateEdgeOptions{}); err != nil {
			return err
		}
		for range 2 {
			edge, err := tx.CreateEdge(source.ID, middle.ID, "STEP", CreateEdgeOptions{})
			if err != nil {
				return err
			}
			first = append(first, edge.ID)
			if len(first) == 1 {
				if _, err := tx.CreateEdge(other.ID, a.ID, "STEP", CreateEdgeOptions{}); err != nil {
					return err
				}
			}
		}
		for _, target := range []Node{z, a} {
			edge, err := tx.CreateEdge(middle.ID, target.ID, "STEP", CreateEdgeOptions{})
			if err != nil {
				return err
			}
			second = append(second, edge.ID)
		}
		return nil
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}
	return db, sourceID, first, second
}
