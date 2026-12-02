package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/store"
)

func TestQueryPropertyIndexOverlayReadsNodeChanges(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	var keep, changed, removed, deleted Node
	if err := db.Update(func(tx *Tx) error {
		var err error
		keep, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}})
		if err != nil {
			return err
		}
		changed, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "old"}})
		if err != nil {
			return err
		}
		removed, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}})
		if err != nil {
			return err
		}
		deleted, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "k"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if err := tx.SetProperty(changed.ID, "k", "hit"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Query(`MATCH (n) WHERE id(n) = $id REMOVE n.k`, map[string]any{"id": int64(removed.ID)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteNode(deleted.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}}); err != nil {
		t.Fatal(err)
	}
	assertIndexedNodeQuery(t, tx, `MATCH (n:Item) WHERE n.k = "hit" RETURN count(n) AS count`, 3)
	_ = keep
}

func TestQueryPropertyIndexOverlayReadsPriorQueryWrites(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.Query(`CREATE (n:Item {key: "new", value: 1})`, nil); err != nil {
			return err
		}
		_, err := tx.Query(`MATCH (n:Item) WHERE n.key = "new" SET n.value = n.value + 1`, nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	result, err := db.Query(`MATCH (n:Item) WHERE n.key = "new" RETURN n.value AS value`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["value"] != int64(2) {
		t.Fatalf("rows = %#v, want one value 2", result.Rows)
	}
}

func TestQueryPropertyIndexOverlayPriorUpdatesAndDeletes(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	if _, err := db.Query(`CREATE (:Item {key: "old", id: 1}), (:Item {key: "old", id: 2})`, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		queries := []string{
			`MATCH (n:Item) WHERE n.id = 1 SET n.key = "new"`,
			`MATCH (n:Item) WHERE n.id = 2 DELETE n`,
			`MATCH (n:Item) WHERE n.key = "old" SET n.wrong = true`,
			`MATCH (n:Item) WHERE n.key = "new" SET n.value = 1`,
			`MATCH (n:Item) WHERE n.key = "new" SET n.value = n.value + 1`,
		}
		for _, query := range queries {
			if _, err := tx.Query(query, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	result, err := db.Query(`MATCH (n:Item) WHERE n.key = "new" RETURN n.value AS value, n.wrong AS wrong`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["value"] != int64(2) || result.Rows[0]["wrong"] != nil {
		t.Fatalf("rows = %#v, want value 2 and no wrong property", result.Rows)
	}
}

func TestQueryPropertyIndexOverlayAdmitsMergedWriteSet(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "new"}}); err != nil {
		t.Fatal(err)
	}
	fork := *tx
	fork.graph = store.CloneGraphStateShallow(tx.graph)
	fork.base = tx.graph
	fork.changes = newTxChanges(tx.changes.baseCommitID)
	fork.changes.queryIndexOverlay = tx.changes
	if _, err := fork.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "new"}}); err != nil {
		t.Fatal(err)
	}
	plan, err := parseQuery(`MATCH (n:Item) WHERE n.key = "new" RETURN n`)
	if err != nil {
		t.Fatal(err)
	}
	pattern := plan.matchPatterns[0].(nodePattern)
	budget := newQueryBudget(context.Background(), QueryOptions{MaxBytes: 31})
	_, _, err = plan.indexedNodeIDs(&fork, pattern, nil, ^uint(0), budget)
	releaseQueryBudget(budget)
	if !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("merged overlay low-byte error = %v", err)
	}

	budget = newQueryBudget(context.Background(), QueryOptions{MaxBytes: 4096})
	ids, found, err := plan.indexedNodeIDs(&fork, pattern, nil, ^uint(0), budget)
	if err != nil || !found || len(ids) != 2 {
		t.Fatalf("merged overlay ids = %v, found %v, err %v", ids, found, err)
	}
	if budget.bytes != 0 {
		t.Fatalf("merged overlay retained %d temporary bytes", budget.bytes)
	}
	releaseQueryBudget(budget)
}

func TestQueryPropertyIndexOverlaySkipsAllocationWithoutIndex(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}}); err != nil {
		t.Fatal(err)
	}
	fork := *tx
	fork.graph = store.CloneGraphStateShallow(tx.graph)
	fork.base = tx.graph
	fork.changes = newTxChanges(tx.changes.baseCommitID)
	fork.changes.queryIndexOverlay = tx.changes
	if _, err := fork.CreateNode(CreateNodeOptions{Labels: []string{"Item"}}); err != nil {
		t.Fatal(err)
	}
	plan, err := parseQuery(`MATCH (n:Item) WHERE n.key = "new" RETURN n`)
	if err != nil {
		t.Fatal(err)
	}
	budget := newQueryBudget(context.Background(), QueryOptions{MaxBytes: 1})
	defer releaseQueryBudget(budget)
	_, found, err := plan.indexedNodeIDs(&fork, plan.matchPatterns[0].(nodePattern), nil, ^uint(0), budget)
	if err != nil || found {
		t.Fatalf("index lookup without index: found %v, err %v", found, err)
	}
}

func TestQueryPropertyIndexOverlayReadsEdgeChanges(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	var left, right Node
	var changed, removed Edge
	if err := db.Update(func(tx *Tx) error {
		var err error
		left, err = tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		right, err = tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		changed, err = tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"k": "old"}})
		if err != nil {
			return err
		}
		removed, err = tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"k": "hit"}})
		if err != nil {
			return err
		}
		_, err = tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"k": "hit"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateEdgePropertyIndex("LINK", "k"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if err := tx.SetEdgeProperty(changed.ID, "k", "hit"); err != nil {
		t.Fatal(err)
	}
	if err := tx.RemoveEdgeProperty(removed.ID, "k"); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteEdge(left.ID, right.ID, "LINK"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"k": "hit"}}); err != nil {
		t.Fatal(err)
	}
	result, err := tx.Query(`MATCH ()-[r:LINK]->() WHERE r.k = "hit" RETURN count(r) AS count`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := result.Rows[0]["count"]; got != int64(2) {
		t.Fatalf("edge count = %v, want 2", got)
	}
}

func TestQueryPropertyIndexOverlayReadsPriorQueryEdgeWrites(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	if err := db.CreateEdgePropertyIndex("LINK", "key"); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.Query(`CREATE (:Item)-[:LINK {key: "new", value: 1}]->(:Item)`, nil); err != nil {
			return err
		}
		_, err := tx.Query(`MATCH ()-[r:LINK]->() WHERE r.key = "new" SET r.value = r.value + 1`, nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	result, err := db.Query(`MATCH ()-[r:LINK]->() WHERE r.key = "new" RETURN r.value AS value`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["value"] != int64(2) {
		t.Fatalf("rows = %#v, want one value 2", result.Rows)
	}
}

func TestQueryPropertyIndexOverlayAdmitsMergedEdgeWriteSet(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	var left, right Node
	if err := db.Update(func(tx *Tx) error {
		var err error
		left, err = tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		right, err = tx.CreateNode(CreateNodeOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateEdgePropertyIndex("LINK", "key"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"key": "new"}}); err != nil {
		t.Fatal(err)
	}
	fork := *tx
	fork.graph = store.CloneGraphStateShallow(tx.graph)
	fork.base = tx.graph
	fork.changes = newTxChanges(tx.changes.baseCommitID)
	fork.changes.queryIndexOverlay = tx.changes
	if _, err := fork.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"key": "new"}}); err != nil {
		t.Fatal(err)
	}
	plan, err := parseQuery(`MATCH ()-[r:LINK]->() WHERE r.key = "new" RETURN r`)
	if err != nil {
		t.Fatal(err)
	}
	pattern := plan.matchPatterns[0].(edgePattern)
	budget := newQueryBudget(context.Background(), QueryOptions{MaxBytes: 31})
	_, _, err = plan.indexedEdgeIDs(&fork, pattern, nil, budget)
	if !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("merged edge overlay low-byte error = %v", err)
	}
	if budget.bytes != 0 {
		t.Fatalf("merged edge overlay retained %d temporary bytes after rejection", budget.bytes)
	}
	releaseQueryBudget(budget)

	budget = newQueryBudget(context.Background(), QueryOptions{MaxBytes: 4096})
	ids, found, err := plan.indexedEdgeIDs(&fork, pattern, nil, budget)
	if err != nil || !found || len(ids) != 2 {
		t.Fatalf("merged edge overlay ids = %v, found %v, err %v", ids, found, err)
	}
	if budget.bytes != 0 {
		t.Fatalf("merged edge overlay retained %d temporary bytes", budget.bytes)
	}
	releaseQueryBudget(budget)
}

func TestQueryPropertyIndexOverlayRespectsLowByteBudget(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	var left, right Node
	if err := db.Update(func(tx *Tx) error {
		var err error
		left, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}})
		if err != nil {
			return err
		}
		right, err = tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		_, err = tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"k": "hit"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "k"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateEdgePropertyIndex("LINK", "k"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.CreateEdge(left.ID, right.ID, "LINK", CreateEdgeOptions{Properties: map[string]any{"k": "hit"}}); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		`MATCH (n:Item) WHERE n.k = "hit" RETURN n`,
		`MATCH ()-[r:LINK]->() WHERE r.k = "hit" RETURN r`,
	} {
		plan, err := parseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		budget := newQueryBudget(context.Background(), QueryOptions{MaxBytes: 8})
		var queryErr error
		switch pattern := plan.matchPatterns[0].(type) {
		case nodePattern:
			_, _, queryErr = plan.indexedNodeIDs(tx, pattern, nil, ^uint(0), budget)
		case edgePattern:
			_, _, queryErr = plan.indexedEdgeIDs(tx, pattern, nil, budget)
		}
		releaseQueryBudget(budget)
		if !errors.Is(queryErr, ErrResourceLimit) {
			t.Fatalf("%s low-byte budget error = %v", query, queryErr)
		}
	}
}

func TestQueryPropertyIndexOverlayManyUpsertsKeepsPublicResultsSorted(t *testing.T) {
	db := openQueryIndexOverlayDB(t)
	var base Node
	if err := db.Update(func(tx *Tx) error {
		var err error
		base, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "k"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	want := []int64{int64(base.ID)}
	for range 3 {
		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"k": "hit"}})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, int64(node.ID))
	}
	result, err := tx.Query(`MATCH (n:Item) WHERE n.k = "hit" RETURN id(n) AS id ORDER BY id`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != len(want) {
		t.Fatalf("rows = %#v, want %v ids", result.Rows, len(want))
	}
	for index, row := range result.Rows {
		if got := row["id"]; got != want[index] {
			t.Fatalf("row %d id = %v, want %d", index, got, want[index])
		}
	}
}

func openQueryIndexOverlayDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(t.TempDir()+"/overlay.ltdb", OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func assertIndexedNodeQuery(t *testing.T, tx *Tx, query string, want int64) {
	t.Helper()
	plan, err := parseQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	pattern := plan.matchPatterns[0].(nodePattern)
	budget := newQueryBudget(context.Background(), QueryOptions{})
	_, found, err := plan.indexedNodeIDs(tx, pattern, nil, ^uint(0), budget)
	releaseQueryBudget(budget)
	if err != nil || !found {
		t.Fatalf("node index overlay = found %v, err %v", found, err)
	}
	result, err := tx.Query(query, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := result.Rows[0]["count"]; got != want {
		t.Fatalf("node count = %v, want %d", got, want)
	}
}
