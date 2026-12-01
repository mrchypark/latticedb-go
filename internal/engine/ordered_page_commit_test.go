package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/store"
)

func TestOrderedPageApplySavepointRollback(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}})
	if err != nil {
		t.Fatal(err)
	}
	delta, err := tx.preparePageCommit()
	if err != nil {
		t.Fatal(err)
	}
	write, err := db.pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer write.Rollback()
	page := &store.PageGraph{Tx: write}
	before, err := page.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	savepoint, err := write.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.applyPageCommit(context.Background(), page, delta, before.CommitID+1); err != nil {
		t.Fatal(err)
	}
	if got, err := page.GetNode(node.ID); err != nil || got == nil {
		t.Fatalf("applied node = %v, %v", got, err)
	}
	if err := savepoint.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got, err := page.GetNode(node.ID); err != nil || got != nil {
		t.Fatalf("rolled-back node = %v, %v", got, err)
	}
	after, err := page.Catalog()
	if err != nil || after.CommitID != before.CommitID || after.History != before.History {
		t.Fatalf("rolled-back catalog = %+v, %v; want commit %d and original history", after, err, before.CommitID)
	}
}

func TestOrderedPageRunnerIsolatesRejectedChildren(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateNodePropertyIndex("Item", "key"); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.CreateGraphConstraint(store.GraphConstraint{Name: "required", Label: "Required", Property: "value", Kind: store.ConstraintKindRequired})
	}); err != nil {
		t.Fatal(err)
	}
	var seed uint64
	if err := db.Update(func(tx *Tx) error {
		n, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Seed"}, Properties: map[string]any{"payload": strings.Repeat("x", 256<<10)}})
		seed = n.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	initial := db.commitID
	want := errors.New("rejected callback")
	var id uint64
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(tx *Tx) error {
			n, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"key": "a", "value": int64(1)}})
			id = n.ID
			return err
		},
		func(tx *Tx) error {
			_, err := tx.Query(`MATCH (n:Item) WHERE n.key = "a" SET n.value = 2`, nil)
			return err
		},
		func(tx *Tx) error {
			if err := tx.SetProperty(id, "value", int64(99)); err != nil {
				return err
			}
			return want
		},
		func(tx *Tx) error { return tx.SetProperty(seed, "payload", "rejected") },
		func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Required"}})
			return err
		},
		func(tx *Tx) error {
			got, err := tx.Query(`MATCH (n:Item) WHERE n.key = "a" RETURN n.value AS value`, nil)
			if err != nil {
				return err
			}
			if len(got.Rows) != 1 || got.Rows[0]["value"] != int64(2) {
				return errors.New("rejected callback leaked into later child")
			}
			n, err := tx.graph.ReadNode(seed)
			if err != nil {
				return err
			}
			if n == nil || n.Properties.Get("payload") != strings.Repeat("x", 256<<10) {
				return errors.New("rejected page apply leaked into later child")
			}
			return tx.SetProperty(id, "value", int64(3))
		},
	}, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 6 || results[0].state != orderedPageCommitted || results[1].state != orderedPageCommitted || results[2].state != orderedPageRejected || !errors.Is(results[2].err, want) || results[3].state != orderedPageRejected || !errors.Is(results[3].err, ErrResourceLimit) || results[4].state != orderedPageRejected || !errors.Is(results[4].err, store.ErrConstraintViolation) || results[5].state != orderedPageCommitted {
		t.Fatalf("results = %+v", results)
	}
	for i, result := range results {
		if !result.evaluated {
			t.Fatalf("child %d not marked evaluated", i)
		}
	}
	if results[0].commitID != initial+1 || results[1].commitID != initial+2 || results[5].commitID != initial+3 || results[2].commitID != 0 || results[3].commitID != 0 || results[4].commitID != 0 {
		t.Fatalf("commit IDs = %+v", results)
	}
	if db.commitID != initial+3 {
		t.Fatalf("commit ID = %d, want %d", db.commitID, initial+3)
	}
	if err := parent.Rollback(); err != nil {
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
	n, err := db.graph.ReadNode(id)
	if err != nil || n == nil || n.Properties.Get("value") != int64(3) {
		t.Fatalf("reopened node = %v, %v", n, err)
	}
	n, err = db.graph.ReadNode(seed)
	if err != nil || n == nil || n.Properties.Get("payload") != strings.Repeat("x", 256<<10) {
		t.Fatalf("reopened seed changed, err = %v", err)
	}
}

func TestOrderedPageRunnerKeepsLastAcceptedCatalogAfterFinalLimit(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var seed uint64
	if err := db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Seed"}, Properties: map[string]any{"payload": strings.Repeat("x", 256<<10)}})
		if err == nil {
			seed = node.ID
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	initial := db.commitID
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(child *Tx) error {
			_, err := child.CreateNode(CreateNodeOptions{Labels: []string{"Accepted"}})
			return err
		},
		func(child *Tx) error {
			return child.SetProperty(seed, "payload", "rejected")
		},
	}, 64<<10)
	if err != nil || len(results) != 2 || results[0].state != orderedPageCommitted || results[1].state != orderedPageRejected || !errors.Is(results[1].err, ErrResourceLimit) {
		t.Fatalf("results=%+v error=%v", results, err)
	}
	if db.commitID != initial+1 {
		t.Fatalf("commit ID=%d, want %d", db.commitID, initial+1)
	}
	if err := parent.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Next"}})
		return err
	}); err != nil {
		t.Fatalf("update after final rejected child: %v", err)
	}
	if db.commitID != initial+2 {
		t.Fatalf("next commit ID=%d, want %d", db.commitID, initial+2)
	}
}

func TestOrderedPageRunnerCommitAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	archive := filepath.Join(t.TempDir(), "archive")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	old, err := db.BeginSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	initial := db.commitID
	var id uint64
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(child *Tx) error {
			n, err := child.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"value": int64(1)}})
			id = n.ID
			return err
		},
		func(child *Tx) error { return child.SetProperty(id, "value", int64(2)) },
	}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].state != orderedPageCommitted || results[1].state != orderedPageCommitted {
		t.Fatalf("results = %+v", results)
	}
	if err := parent.Rollback(); err != nil {
		t.Fatal(err)
	}
	if db.commitID != initial+2 {
		t.Fatalf("commit ID = %d", db.commitID)
	}
	if n, err := old.graph.ReadNode(id); err != nil || n != nil {
		t.Fatalf("old snapshot node = %v, %v", n, err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	firstCommit := initial + 1
	firstRestored := filepath.Join(t.TempDir(), "restored-first")
	if metadata, err := RestoreBackup(context.Background(), archive, firstRestored, BackupRestoreOptions{CommitID: &firstCommit}); err != nil || metadata.CommitID != firstCommit {
		t.Fatalf("restored first group commit = %+v, %v", metadata, err)
	}
	firstDB, err := Open(firstRestored, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	firstNode, err := firstDB.graph.ReadNode(id)
	if closeErr := firstDB.Close(); err != nil {
		t.Fatal(err)
	} else if closeErr != nil {
		t.Fatal(closeErr)
	}
	if firstNode == nil || firstNode.Properties.Get("value") != int64(1) {
		t.Fatalf("first logical restore node = %#v, %v", firstNode, err)
	}
	restored := filepath.Join(t.TempDir(), "restored")
	if metadata, err := RestoreBackup(context.Background(), archive, restored, BackupRestoreOptions{}); err != nil || metadata.CommitID != initial+2 {
		t.Fatalf("restored backup = %+v, %v", metadata, err)
	}
	restoredDB, err := Open(restored, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	restoredNode, err := restoredDB.graph.ReadNode(id)
	if err != nil || restoredNode == nil || restoredNode.Properties.Get("value") != int64(2) {
		t.Fatalf("restored node = %v, %v", restoredNode, err)
	}
	if err := restoredDB.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	node, err := db.graph.ReadNode(id)
	if err != nil || node == nil || node.Properties.Get("value") != int64(2) {
		t.Fatalf("reopened node = %v, %v", node, err)
	}
	feed, err := db.ReadStream(changeStreamName, 0, 100, 0)
	if err != nil || len(feed) < 2 {
		t.Fatalf("reopened changefeed = %v, %v", feed, err)
	}
	for i := 1; i < len(feed); i++ {
		if feed[i].Sequence != feed[i-1].Sequence+1 {
			t.Fatalf("changefeed sequences: %v", feed)
		}
	}
}

func TestOrderedPageGroupCertificateAcknowledgedAfterArchiveHead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	archive := filepath.Join(t.TempDir(), "archive")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	initial := db.commitID
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(child *Tx) error {
			_, err := child.CreateNode(CreateNodeOptions{Labels: []string{"First"}})
			return err
		},
		func(child *Tx) error {
			_, err := child.CreateNode(CreateNodeOptions{Labels: []string{"Second"}})
			return err
		},
	}, 1<<20)
	if err != nil || len(results) != 2 || results[0].state != orderedPageCommitted || results[1].state != orderedPageCommitted {
		t.Fatalf("ordered commit results=%+v error=%v", results, err)
	}
	if err := parent.Rollback(); err != nil {
		t.Fatal(err)
	}
	read, err := db.pages.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	group, err := read.Get("archive-outbox-groups", pageCommitKey(initial+1))
	if rollbackErr := read.Rollback(); err != nil {
		t.Fatal(err)
	} else if rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	if len(group) != 9 {
		t.Fatalf("ordered group certificate = %x, %v", group, err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Acknowledge"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	read, err = db.pages.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	group, err = read.Get("archive-outbox-groups", pageCommitKey(initial+1))
	if rollbackErr := read.Rollback(); err != nil {
		t.Fatal(err)
	} else if rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	if err != nil || group != nil {
		t.Fatalf("acknowledged ordered group certificate = %x, %v", group, err)
	}
}

func TestOrderedPageRunnerRejectsCancellationAndSavepointLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
		limit  uint64
		want   error
	}{
		{"canceled", true, 1 << 20, context.Canceled},
		{"savepoint limit", false, 1, ErrResourceLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			parent, err := db.Begin(false)
			if err != nil {
				t.Fatal(err)
			}
			defer parent.Rollback()
			initial := db.commitID
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			results, err := parent.commitOrderedPages(ctx, []func(*Tx) error{func(child *Tx) error {
				_, err := child.CreateNode(CreateNodeOptions{Labels: []string{"Item"}})
				if tc.cancel {
					cancel()
				}
				return err
			}}, tc.limit)
			if tc.cancel && !errors.Is(err, tc.want) || !tc.cancel && (err != nil || results[0].state != orderedPageRejected || !errors.Is(results[0].err, tc.want)) || db.commitID != initial {
				t.Fatalf("error = %v, commit ID = %d", err, db.commitID)
			}
			if count, err := db.graph.NodeCount(); err != nil || count != 0 {
				t.Fatalf("node count = %d, %v", count, err)
			}
		})
	}
}

func TestOrderedPageRunnerCancellationLeavesAcceptedUnsettled(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	called := false
	initial := db.commitID
	want := errors.New("rejected after tentative child")
	canceledCause := errors.New("callback stopped")
	results, err := parent.commitOrderedPages(ctx, []func(*Tx) error{
		func(tx *Tx) error { _, err := tx.CreateNode(CreateNodeOptions{}); return err },
		func(*Tx) error { return want },
		func(*Tx) error { cancel(); return canceledCause },
		func(*Tx) error { called = true; return nil },
	}, 1<<20)
	if !errors.Is(err, context.Canceled) || called || db.commitID != initial {
		t.Fatalf("error = %v, called = %v, commit ID = %d", err, called, db.commitID)
	}
	for _, result := range results {
		if result.state != orderedPageUnsettled || result.commitID != 0 {
			t.Fatalf("results = %+v", results)
		}
	}
	if !results[0].evaluated || !results[1].evaluated || !results[2].evaluated || results[3].evaluated || !errors.Is(results[1].err, want) || !errors.Is(results[2].err, canceledCause) {
		t.Fatalf("results = %+v", results)
	}
}

func TestOrderedPageRunnerCommitFailureLeavesRejectionsUnsettled(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	snapshot, err := db.BeginSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()
	initial := db.commitID
	want := errors.New("rejected after tentative child")
	results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
		func(tx *Tx) error { _, err := tx.CreateNode(CreateNodeOptions{}); return err },
		func(*Tx) error { return want },
		func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Large"}, Properties: map[string]any{"payload": strings.Repeat("x", 2<<20)}})
			return err
		},
	}, 8<<20)
	if !errors.Is(err, ErrResourceLimit) || !errors.Is(err, pagestore.ErrSnapshotGrowth) || db.commitID != initial {
		t.Fatalf("commit error = %v, commit ID = %d", err, db.commitID)
	}
	for _, result := range results {
		if result.state != orderedPageUnsettled || !result.evaluated || result.commitID != 0 {
			t.Fatalf("results = %+v", results)
		}
	}
	if !errors.Is(results[1].err, want) {
		t.Fatalf("rejection cause = %v", results[1].err)
	}
}

func TestOrderedPageApplyIntermediateLogicalCommits(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	parent, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Rollback()
	write, err := db.pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer write.Rollback()
	page := &store.PageGraph{Tx: write}
	initial, err := page.Catalog()
	if err != nil {
		t.Fatal(err)
	}

	first, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	node, err := first.tx.CreateNode(CreateNodeOptions{Labels: []string{"Item"}, Properties: map[string]any{"value": int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	firstTx := *first.tx
	if err := first.accept(ctx); err != nil {
		t.Fatal(err)
	}
	firstDelta, err := firstTx.preparePageCommit()
	if err != nil {
		t.Fatal(err)
	}
	firstSavepoint, err := write.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	firstCatalog, err := firstTx.applyPageCommit(ctx, page, firstDelta, initial.CommitID+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := firstSavepoint.Commit(); err != nil {
		t.Fatal(err)
	}
	if got, err := page.GetNode(node.ID); err != nil || got == nil || got.Properties.Get("value") != int64(1) {
		t.Fatalf("first logical commit node = %v, %v", got, err)
	}

	second, err := parent.beginOrderedChildOverlay()
	if err != nil {
		t.Fatal(err)
	}
	if err := second.tx.SetProperty(node.ID, "value", int64(2)); err != nil {
		t.Fatal(err)
	}
	secondTx := *second.tx
	if err := second.accept(ctx); err != nil {
		t.Fatal(err)
	}
	secondDelta, err := secondTx.preparePageCommit()
	if err != nil {
		t.Fatal(err)
	}
	secondSavepoint, err := write.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	secondCatalog, err := secondTx.applyPageCommit(ctx, page, secondDelta, firstCatalog.CommitID+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := secondSavepoint.Commit(); err != nil {
		t.Fatal(err)
	}
	if got, err := page.GetNode(node.ID); err != nil || got == nil || got.Properties.Get("value") != int64(2) {
		t.Fatalf("second logical commit node = %v, %v", got, err)
	}
	if secondCatalog.CommitID != initial.CommitID+2 || firstCatalog.History == initial.History || secondCatalog.History == firstCatalog.History {
		t.Fatal("logical commit IDs or histories did not advance in order")
	}
	if old, err := firstTx.graph.ReadNode(node.ID); err != nil || old == nil || old.Properties.Get("value") != int64(1) {
		t.Fatalf("first child graph after second commit = %v, %v", old, err)
	}
}
