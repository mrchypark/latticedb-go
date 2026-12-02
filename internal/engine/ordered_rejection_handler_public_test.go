package engine_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestOrderedUpdateItemsHandlerPublishesFreshRejectionStage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-items")
	db := openOrderedItemsDB(t, path, true)
	cause := errors.New("reject command")
	var prefixID, failedID, nextID uint64
	handlerCalls, nextCalls := 0, 0
	results, err := db.OrderedUpdateItemsContext(context.Background(), []latticedb.OrderedUpdateItem{
		{
			Apply: func(tx *latticedb.Tx) error {
				node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"stage": "prefix"}})
				prefixID = node.ID
				if err != nil {
					return err
				}
				return tx.PutAppMetadata([]byte("receipt/prefix"), []byte("applied"))
			},
		},
		{
			Apply: func(tx *latticedb.Tx) error {
				node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"stage": "failed"}})
				failedID = node.ID
				if err != nil {
					return err
				}
				if err := tx.PutAppMetadata([]byte("receipt/success"), []byte("must-not-publish")); err != nil {
					return err
				}
				return cause
			},
			OnReject: func(tx *latticedb.Tx, got error) error {
				handlerCalls++
				if !errors.Is(got, cause) {
					return got
				}
				prefix, err := tx.GetNode(prefixID)
				if err != nil || prefix == nil {
					return errors.New("handler cannot see accepted prefix")
				}
				failed, err := tx.GetNode(failedID)
				if err != nil || failed != nil {
					return errors.New("handler can see rejected item changes")
				}
				if _, found, err := tx.GetAppMetadata([]byte("receipt/success")); err != nil || found {
					return errors.New("handler can see rejected success receipt")
				}
				return tx.PutAppMetadata([]byte("receipt/rejection"), []byte("recorded"))
			},
		},
		{
			Apply: func(tx *latticedb.Tx) error {
				nextCalls++
				if value, found, err := tx.GetAppMetadata([]byte("receipt/rejection")); err != nil || !found || string(value) != "recorded" {
					return errors.New("next item cannot see rejection receipt")
				}
				node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"stage": "next"}})
				nextID = node.ID
				return err
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if handlerCalls != 1 || nextCalls != 1 || len(results) != 3 || results[0].Outcome != latticedb.OrderedUpdateCommitted || results[0].CommitID == 0 || results[1].Outcome != latticedb.OrderedUpdateRejected || results[1].CommitID != 0 || !errors.Is(results[1].Err, cause) || results[2].Outcome != latticedb.OrderedUpdateCommitted || results[2].CommitID != results[0].CommitID+2 {
		t.Fatalf("results=%+v handler=%d next=%d", results, handlerCalls, nextCalls)
	}
	closeOrderedItemsDB(t, db)

	db = openOrderedItemsDB(t, path, false)
	defer closeOrderedItemsDB(t, db)
	assertOrderedItemNode(t, db, prefixID, true)
	assertOrderedItemNode(t, db, failedID, false)
	assertOrderedItemNode(t, db, nextID, true)
	assertOrderedItemReceipt(t, db, "receipt/prefix", "applied", true)
	assertOrderedItemReceipt(t, db, "receipt/success", "", false)
	assertOrderedItemReceipt(t, db, "receipt/rejection", "recorded", true)
}

func TestOrderedUpdateItemsNilOrFailedHandlerAbortsWithoutRecursion(t *testing.T) {
	for _, test := range []struct {
		name             string
		handler          func(*latticedb.Tx, error) error
		wantHandlerCalls int
	}{
		{name: "nil handler"},
		{
			name: "handler error",
			handler: func(*latticedb.Tx, error) error {
				return errors.New("handler failed")
			},
			wantHandlerCalls: 1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ordered-items")
			db := openOrderedItemsDB(t, path, true)
			cause := errors.New("apply failed")
			var prefixID uint64
			handlerCalls, suffixCalls := 0, 0
			handler := test.handler
			if handler != nil {
				original := handler
				handler = func(tx *latticedb.Tx, got error) error {
					handlerCalls++
					return original(tx, got)
				}
			}
			results, err := db.OrderedUpdateItems([]latticedb.OrderedUpdateItem{
				{Apply: func(tx *latticedb.Tx) error {
					node, err := tx.CreateNode(latticedb.CreateNodeOptions{})
					prefixID = node.ID
					return err
				}},
				{Apply: func(*latticedb.Tx) error { return cause }, OnReject: handler},
				{Apply: func(*latticedb.Tx) error { suffixCalls++; return nil }},
			})
			if !errors.Is(err, latticedb.ErrOrderedUpdateRejected) || suffixCalls != 0 || handlerCalls != test.wantHandlerCalls {
				t.Fatalf("error=%v handlers=%d suffix=%d", err, handlerCalls, suffixCalls)
			}
			assertOrderedItemsUnsettled(t, results, []bool{true, true, false})
			closeOrderedItemsDB(t, db)
			db = openOrderedItemsDB(t, path, false)
			defer closeOrderedItemsDB(t, db)
			assertOrderedItemNode(t, db, prefixID, false)
		})
	}
}

func TestOrderedUpdateItemsHandlerPostCallbackLimitAbortsWithoutRecursiveHandler(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-items-limit")
	db := openOrderedItemsDB(t, path, true)
	seed := strings.Repeat("x", int(latticedb.OrderedUpdateSavepointBytes))
	var seedID, prefixID uint64
	if err := db.Update(func(tx *latticedb.Tx) error {
		node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"payload": seed}})
		seedID = node.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("apply failed")
	handlerCalls, suffixCalls := 0, 0
	results, err := db.OrderedUpdateItems([]latticedb.OrderedUpdateItem{
		{Apply: func(tx *latticedb.Tx) error {
			node, err := tx.CreateNode(latticedb.CreateNodeOptions{})
			prefixID = node.ID
			return err
		}},
		{
			Apply: func(*latticedb.Tx) error { return cause },
			OnReject: func(tx *latticedb.Tx, got error) error {
				handlerCalls++
				if !errors.Is(got, cause) {
					return got
				}
				return tx.SetProperty(seedID, "payload", "replacement")
			},
		},
		{Apply: func(*latticedb.Tx) error { suffixCalls++; return nil }},
	})
	if !errors.Is(err, latticedb.ErrOrderedUpdateRejected) || handlerCalls != 1 || suffixCalls != 0 {
		t.Fatalf("error=%v handlers=%d suffix=%d", err, handlerCalls, suffixCalls)
	}
	assertOrderedItemsUnsettled(t, results, []bool{true, true, false})
	closeOrderedItemsDB(t, db)

	db = openOrderedItemsDB(t, path, false)
	defer closeOrderedItemsDB(t, db)
	assertOrderedItemNode(t, db, prefixID, false)
	if err := db.View(func(tx *latticedb.Tx) error {
		node, err := tx.GetNode(seedID)
		if err != nil || node == nil || node.Properties["payload"] != seed {
			t.Fatalf("seed after handler limit = %#v, %v", node, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedUpdateItemsAllRejectedHandlersCommitAndDuplicatePreservesReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-items-rejected")
	db := openOrderedItemsDB(t, path, true)
	if err := db.Update(func(tx *latticedb.Tx) error {
		return tx.PutAppMetadata([]byte("receipt/duplicate"), []byte("canonical"))
	}); err != nil {
		t.Fatal(err)
	}
	first, second, duplicate := errors.New("first"), errors.New("second"), errors.New("duplicate")
	results, err := db.OrderedUpdateItems([]latticedb.OrderedUpdateItem{
		{
			Apply: func(*latticedb.Tx) error { return first },
			OnReject: func(tx *latticedb.Tx, got error) error {
				if !errors.Is(got, first) {
					return got
				}
				return tx.PutAppMetadata([]byte("receipt/rejection/first"), []byte("recorded"))
			},
		},
		{
			Apply: func(*latticedb.Tx) error { return second },
			OnReject: func(tx *latticedb.Tx, got error) error {
				if !errors.Is(got, second) {
					return got
				}
				return tx.PutAppMetadata([]byte("receipt/rejection/second"), []byte("recorded"))
			},
		},
		{
			Apply: func(tx *latticedb.Tx) error {
				if value, found, err := tx.GetAppMetadata([]byte("receipt/duplicate")); err != nil || !found || string(value) != "canonical" {
					return errors.New("duplicate receipt changed before rejection")
				}
				return duplicate
			},
			OnReject: func(tx *latticedb.Tx, got error) error {
				if !errors.Is(got, duplicate) {
					return got
				}
				return tx.PutAppMetadata([]byte("receipt/rejection/duplicate"), []byte("recorded"))
			},
		},
	})
	if err != nil || len(results) != 3 {
		t.Fatalf("results=%+v err=%v", results, err)
	}
	for i, cause := range []error{first, second, duplicate} {
		if results[i].Outcome != latticedb.OrderedUpdateRejected || results[i].CommitID != 0 || !errors.Is(results[i].Err, cause) {
			t.Fatalf("rejected result %d = %+v", i, results[i])
		}
	}
	for i, result := range results {
		if result.Outcome != latticedb.OrderedUpdateRejected || result.CommitID != 0 {
			t.Fatalf("all-rejected result %d = %+v", i, result)
		}
	}
	next, err := db.OrderedUpdateItems([]latticedb.OrderedUpdateItem{{Apply: func(*latticedb.Tx) error { return nil }}})
	if err != nil || len(next) != 1 || next[0].Outcome != latticedb.OrderedUpdateCommitted || next[0].CommitID != 5 {
		t.Fatalf("post-handler commit=%+v err=%v, want commit ID 5", next, err)
	}
	closeOrderedItemsDB(t, db)

	db = openOrderedItemsDB(t, path, false)
	defer closeOrderedItemsDB(t, db)
	assertOrderedItemReceipt(t, db, "receipt/duplicate", "canonical", true)
	for _, key := range []string{"receipt/rejection/first", "receipt/rejection/second", "receipt/rejection/duplicate"} {
		assertOrderedItemReceipt(t, db, key, "recorded", true)
	}
}

func openOrderedItemsDB(t *testing.T, path string, create bool) *latticedb.DB {
	t.Helper()
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: create})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func closeOrderedItemsDB(t *testing.T, db *latticedb.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func assertOrderedItemsUnsettled(t *testing.T, results []latticedb.OrderedUpdateResult, evaluated []bool) {
	t.Helper()
	if len(results) != len(evaluated) {
		t.Fatalf("result count=%d want=%d", len(results), len(evaluated))
	}
	for i, result := range results {
		if result.Evaluated != evaluated[i] || result.Outcome != latticedb.OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("result %d = %+v", i, result)
		}
	}
}

func assertOrderedItemNode(t *testing.T, db *latticedb.DB, id uint64, want bool) {
	t.Helper()
	if id == 0 && !want {
		return
	}
	if err := db.View(func(tx *latticedb.Tx) error {
		node, err := tx.GetNode(id)
		if err != nil || (node != nil) != want {
			t.Fatalf("node %d = %#v, %v; want present=%t", id, node, err, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertOrderedItemReceipt(t *testing.T, db *latticedb.DB, key, want string, found bool) {
	t.Helper()
	if err := db.View(func(tx *latticedb.Tx) error {
		value, got, err := tx.GetAppMetadata([]byte(key))
		if err != nil || got != found || got && string(value) != want {
			t.Fatalf("receipt %q = %q found=%t err=%v; want %q found=%t", key, value, got, err, want, found)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
