package store

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestBorrowedPageDecodeOwnsRecordsAfterReopenAndClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owned")
	db, err := pagestore.Open(path, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	p := &PageGraph{Tx: tx}
	props := PropertiesFromMap(map[string]any{"body": strings.Repeat("owned", 100), "bytes": []byte{1, 2, 3}, "nested": []any{map[string]any{"x": "value"}}})
	if err := p.PutNode(&NodeRecord{ID: 1, Labels: []string{"Doc"}, Properties: props}); err != nil {
		t.Fatal(err)
	}
	if err := p.PutEdge(&EdgeRecord{ID: 2, SourceID: 1, TargetID: 1, Type: "SELF", Properties: props}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = pagestore.Open(path, pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err = db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	p = &PageGraph{Tx: tx}
	budget := &recordReadTestBudget{maxWork: 1 << 20, maxBytes: 1 << 20}
	ctx := WithPageReadBudget(context.Background(), budget)
	node, nl, err := p.ReadNodeOwned(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	edge, el, err := p.ReadEdgeOwned(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if node.ID != 1 || edge.ID != 2 || edge.Type != "SELF" || !reflect.DeepEqual(node.Labels, []string{"Doc"}) || !reflect.DeepEqual(node.Properties, props) || !reflect.DeepEqual(edge.Properties, props) {
		t.Fatalf("records lost ownership: node=%+v edge=%+v", node, edge)
	}
	if budget.bytes == 0 {
		t.Fatal("live records lost admission")
	}
	nl.Release()
	el.Release()
	if budget.bytes != 0 {
		t.Fatalf("retained=%d", budget.bytes)
	}
}

func TestBorrowedPageVisitorCanReenterSameTransaction(t *testing.T) {
	db, err := pagestore.Open(filepath.Join(t.TempDir(), "reenter"), pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	p := &PageGraph{Tx: tx}
	if err := p.PutNode(&NodeRecord{ID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := p.PutEdge(&EdgeRecord{ID: 2, SourceID: 1, TargetID: 1, Type: "SELF"}); err != nil {
		t.Fatal(err)
	}
	budget := &recordReadTestBudget{maxWork: 1 << 20, maxBytes: 1 << 20}
	ctx := WithPageReadBudget(context.Background(), budget)
	visit := func(node *NodeRecord) error {
		if node == nil {
			t.Fatal("missing node")
		}
		edge, err := p.GetEdge(2) // Must run after ReadBounded releases tx.mu.
		if err == nil && (edge == nil || edge.SourceID != node.ID) {
			t.Fatal("missing edge")
		}
		return err
	}
	if err := p.VisitNode(ctx, 1, visit); err != nil {
		t.Fatal(err)
	}
	if err := p.VisitNodes(ctx, visit); err != nil {
		t.Fatal(err)
	}
	called := false
	if err := p.VisitNode(ctx, 99, func(node *NodeRecord) error {
		called = true
		if node != nil {
			t.Fatal("unexpected node")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !called || budget.bytes != 0 {
		t.Fatalf("called=%v retained=%d", called, budget.bytes)
	}
}
