package engine

import (
	"context"
	"errors"
	"testing"
)

func TestTraversalEndpointReusesOnlyLiveReadBinding(t *testing.T) {
	db := querySourceFixture(t, 2, 128)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := newQueryBudget(ctx, QueryOptions{MaxBytes: 1 << 20})
	defer releaseQueryBudget(budget)
	outer := budget.sourceScope()
	defer outer.close()
	node, err := budget.readNode(tx.graph, 1)
	if err != nil || node == nil {
		t.Fatalf("node=%v err=%v", node, err)
	}
	row := queryRow{slots: []boundValue{{Node: node, Bound: true}}, index: map[string]int{"n": 0}}
	charged := budget.sourceBytes
	inner := budget.sourceScope()
	got, err := readTraversalEndpoint(tx, row, "n", 1, budget)
	if err != nil || got != node || budget.sourceBytes != charged {
		t.Fatalf("binding was reread: %p %p bytes=%d want=%d err=%v", got, node, budget.sourceBytes, charged, err)
	}
	inner.close()
	if budget.sourceBytes != charged {
		t.Fatal("reuse released input lease")
	}
	got, err = readTraversalEndpoint(tx, row, "n", 2, budget)
	if err != nil || got == nil || got.ID != 2 {
		t.Fatalf("different ID=%v err=%v", got, err)
	}
	cancel()
	if _, err := readTraversalEndpoint(tx, row, "n", 1, budget); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation=%v", err)
	}
}

func TestTraversalEndpointWritableResolvesCurrentRecord(t *testing.T) {
	db := querySourceFixture(t, 1, 128)
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	budget := newQueryBudget(context.Background(), QueryOptions{MaxBytes: 1 << 20})
	defer releaseQueryBudget(budget)
	scope := budget.sourceScope()
	defer scope.close()
	node, err := budget.readNode(tx.graph, 1)
	if err != nil || node == nil {
		t.Fatalf("node=%v err=%v", node, err)
	}
	row := queryRow{slots: []boundValue{{Node: node, Bound: true}}, index: map[string]int{"n": 0}}
	if _, err := tx.Query(`MATCH (n) WHERE id(n) = 1 SET n.body = "updated" RETURN n.body`, nil); err != nil {
		t.Fatal(err)
	}
	got, err := readTraversalEndpoint(tx, row, "n", 1, budget)
	if err != nil || got == nil {
		t.Fatalf("endpoint=%v err=%v", got, err)
	}
	body, _ := got.Properties.Lookup("body")
	if body != "updated" {
		t.Fatalf("stale endpoint body=%v", body)
	}
}
