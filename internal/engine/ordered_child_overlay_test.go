package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/store"
)

func openOrderedChildOverlayDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "ordered-child-overlays"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return db
}

func TestOrderedChildOverlayAcceptRejectAndAllocationIsolation(t *testing.T) {
	db := openOrderedChildOverlayDB(t)
	defer db.Close()

	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()

	rejected, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	rejectedNode, err := rejected.tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "rejected"}})
	if err != nil {
		t.Fatal(err)
	}
	rejected.reject()
	if exists, err := parent.NodeExists(rejectedNode.ID); err != nil || exists {
		t.Fatalf("rejected child node exists=%v err=%v", exists, err)
	}

	accepted, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	acceptedNode, err := accepted.tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "accepted"}})
	if err != nil {
		t.Fatal(err)
	}
	if acceptedNode.ID <= rejectedNode.ID {
		t.Fatalf("accepted node ID %d did not advance past rejected ID %d", acceptedNode.ID, rejectedNode.ID)
	}
	if err := accepted.accept(context.Background()); err != nil {
		t.Fatal(err)
	}
	if exists, err := parent.NodeExists(acceptedNode.ID); err != nil || !exists {
		t.Fatalf("accepted child node exists=%v err=%v", exists, err)
	}
}

func TestOrderedChildOverlayReadsAcceptedIndexedWritesInOrder(t *testing.T) {
	db := openOrderedChildOverlayDB(t)
	defer db.Close()

	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()

	create, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.tx.Query(`CREATE (:Item {key: "new", value: 1})`, nil); err != nil {
		t.Fatal(err)
	}
	if err := create.accept(context.Background()); err != nil {
		t.Fatal(err)
	}

	update, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := update.tx.Query(`MATCH (n:Item) WHERE n.key = "new" SET n.value = n.value + 1`, nil); err != nil {
		t.Fatal(err)
	}
	if ids, err := update.tx.FindNodesByLabelProperty("Item", "key", "new", 1); err != nil || len(ids) != 1 {
		t.Fatalf("indexed child lookup IDs=%v err=%v", ids, err)
	}
	if result, err := update.tx.Query(`MATCH (n:Item) WHERE n.key = "new" RETURN n.value AS value`, nil); err != nil || len(result.Rows) != 1 || result.Rows[0]["value"] != int64(2) {
		t.Fatalf("child rows = %#v, err=%v; want one value 2", result.Rows, err)
	}
	if err := update.accept(context.Background()); err != nil {
		t.Fatal(err)
	}

	rejected, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rejected.tx.Query(`CREATE (:Item {key: "rejected", value: 1})`, nil); err != nil {
		t.Fatal(err)
	}
	rejected.reject()

	accepted, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := accepted.tx.Query(`CREATE (:Item {key: "later", value: 3})`, nil); err != nil {
		t.Fatal(err)
	}
	if err := accepted.accept(context.Background()); err != nil {
		t.Fatal(err)
	}

	result, err := parent.Query(`MATCH (n:Item) WHERE n.key = "new" RETURN n.value AS value`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["value"] != int64(2) {
		t.Fatalf("rows = %#v, want one value 2", result.Rows)
	}
	result, err = parent.Query(`MATCH (n:Item) WHERE n.key = "later" RETURN n.value AS value`, nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["value"] != int64(3) {
		t.Fatalf("later rows = %#v, err=%v", result.Rows, err)
	}
	if result, err = parent.Query(`MATCH (n:Item) WHERE n.key = "rejected" RETURN n`, nil); err != nil || len(result.Rows) != 0 {
		t.Fatalf("rejected rows = %#v, err=%v", result.Rows, err)
	}
	if len(parent.changes.orderedChildStages) != 3 {
		t.Fatalf("accepted child stages = %d, want 3", len(parent.changes.orderedChildStages))
	}
	first, second := parent.changes.orderedChildStages[0], parent.changes.orderedChildStages[1]
	if first.base == first.graph || second.base != first.graph || second.graph == first.graph {
		t.Fatal("child stages did not retain ordered base/result identities")
	}
	if node, err := first.graph.ReadNode(1); err != nil || node == nil || node.Properties.Get("value") != int64(1) {
		t.Fatalf("first staged graph node=%v err=%v", node, err)
	}
}

func TestOrderedChildOverlayRejectsResourceLimitedStatement(t *testing.T) {
	db := openOrderedChildOverlayDB(t)
	defer db.Close()

	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()

	child, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	_, err = child.tx.QueryContext(context.Background(), `CREATE (:Item {key: "limited"})`, nil, QueryOptions{MaxBytes: 1})
	if !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("resource-limited child error = %v", err)
	}
	child.reject()

	result, err := parent.Query(`MATCH (n:Item) WHERE n.key = "limited" RETURN n`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 0 {
		t.Fatalf("rejected resource-limited child rows = %#v", result.Rows)
	}
}

func TestOrderedChildOverlayRejectsMetadataWithoutLeaking(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-child-metadata")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}

	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := parent.PutAppMetadata([]byte("prior"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	child, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.tx.PutAppMetadata([]byte("rejected"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	child.reject()
	if _, found, err := parent.GetAppMetadata([]byte("rejected")); err != nil || found {
		t.Fatalf("rejected metadata found=%v err=%v", found, err)
	}
	if err := parent.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		if _, found, err := tx.GetAppMetadata([]byte("rejected")); err != nil || found {
			t.Fatalf("persisted rejected metadata found=%v err=%v", found, err)
		}
		value, found, err := tx.GetAppMetadata([]byte("prior"))
		if err != nil || !found || string(value) != "value" {
			t.Fatalf("prior metadata value=%q found=%v err=%v", value, found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedChildOverlayKeepsIndividualMetadataIndexAndStreamDeltas(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "ordered-child-deltas"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()
	child, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	definition := store.PropertyIndexDefinition{Scope: "Item", Property: "key"}
	if !child.tx.graph.NodeProperties.Create(definition) {
		t.Fatal("create child property index")
	}
	child.tx.changes.createNodeIndexes[definition] = struct{}{}
	node, err := child.tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "accepted"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := child.tx.PutAppMetadata([]byte("accepted"), []byte("metadata")); err != nil {
		t.Fatal(err)
	}
	if _, err := child.tx.PublishStreamGetSequence("events", "created", map[string]any{"id": int64(node.ID)}); err != nil {
		t.Fatal(err)
	}
	if err := child.accept(context.Background()); err != nil {
		t.Fatal(err)
	}

	next, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := next.tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "next"}}); err != nil {
		t.Fatal(err)
	}
	if err := next.tx.PutAppMetadata([]byte("next"), []byte("metadata")); err != nil {
		t.Fatal(err)
	}
	if _, err := next.tx.PublishStreamGetSequence("events", "created", map[string]any{"id": int64(node.ID + 1)}); err != nil {
		t.Fatal(err)
	}
	if err := next.accept(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(parent.changes.orderedChildStages) != 2 {
		t.Fatalf("child stage count = %d, want 2", len(parent.changes.orderedChildStages))
	}
	first, second := parent.changes.orderedChildStages[0], parent.changes.orderedChildStages[1]
	if first.base == first.graph || second.base != first.graph || second.graph == first.graph {
		t.Fatal("metadata stages did not retain ordered base/result identities")
	}
	firstChanges, secondChanges := first.changes, second.changes
	if firstChanges == secondChanges || len(firstChanges.upsertNodes) != 1 || len(secondChanges.upsertNodes) != 1 {
		t.Fatalf("node deltas = first:%d second:%d", len(firstChanges.upsertNodes), len(secondChanges.upsertNodes))
	}
	if _, found := firstChanges.appMetadata["accepted"]; !found {
		t.Fatal("first child metadata is missing")
	}
	if _, found := firstChanges.appMetadata["next"]; found {
		t.Fatal("first child retained second metadata")
	}
	if _, found := secondChanges.appMetadata["next"]; !found {
		t.Fatal("second child metadata is missing")
	}
	if len(firstChanges.createNodeIndexes) != 1 || len(secondChanges.createNodeIndexes) != 0 {
		t.Fatalf("index deltas = first:%d second:%d", len(firstChanges.createNodeIndexes), len(secondChanges.createNodeIndexes))
	}
	if len(firstChanges.streamOperations) != 1 || len(secondChanges.streamOperations) != 1 {
		t.Fatalf("stream deltas = first:%d second:%d", len(firstChanges.streamOperations), len(secondChanges.streamOperations))
	}
}

func TestOrderedChildOverlayIndexOverlayAvoidsPointerSliceAllocation(t *testing.T) {
	changes := newTxChanges(0)
	tx := &Tx{changes: changes}
	tx.changes.orderedChildStages = make([]*orderedChildStage, 128)
	for index := range tx.changes.orderedChildStages {
		tx.changes.orderedChildStages[index] = &orderedChildStage{changes: newTxChanges(0)}
	}
	if allocations := testing.AllocsPerRun(100, func() {
		upserts, bytes, err := tx.queryIndexUpserts(true, nil)
		if err != nil || upserts != nil || bytes != 0 {
			t.Fatalf("overlay upserts=%v bytes=%d err=%v", upserts, bytes, err)
		}
	}); allocations != 0 {
		t.Fatalf("query overlay allocations = %v, want 0", allocations)
	}
}
