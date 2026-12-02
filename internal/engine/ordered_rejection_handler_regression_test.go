package engine_test

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestOrderedUpdateItemsPostCallbackLimitRunsHandlerAndPersistsReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-items-savepoint")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	seed := strings.Repeat("x", int(latticedb.OrderedUpdateSavepointBytes))
	var seedID uint64
	if err := db.Update(func(tx *latticedb.Tx) error {
		node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"payload": seed}})
		seedID = node.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	handlerCalls, suffixCalls := 0, 0
	results, err := db.OrderedUpdateItems([]latticedb.OrderedUpdateItem{
		{
			Apply: func(tx *latticedb.Tx) error {
				return tx.SetProperty(seedID, "payload", "changed")
			},
			OnReject: func(tx *latticedb.Tx, cause error) error {
				handlerCalls++
				if !errors.Is(cause, latticedb.ErrResourceLimit) {
					return cause
				}
				node, err := tx.GetNode(seedID)
				if err != nil || node == nil || node.Properties["payload"] != seed {
					return errors.New("handler did not receive the pre-callback graph")
				}
				return tx.PutAppMetadata([]byte("receipt/savepoint-rejected"), []byte("recorded"))
			},
		},
		{
			Apply: func(tx *latticedb.Tx) error {
				suffixCalls++
				value, found, err := tx.GetAppMetadata([]byte("receipt/savepoint-rejected"))
				if err != nil || !found || string(value) != "recorded" {
					return errors.New("suffix cannot see rejection receipt")
				}
				return tx.PutAppMetadata([]byte("receipt/savepoint-suffix"), []byte("applied"))
			},
		},
	})
	if err != nil || handlerCalls != 1 || suffixCalls != 1 || len(results) != 2 ||
		results[0].Outcome != latticedb.OrderedUpdateRejected || results[0].CommitID != 0 || !errors.Is(results[0].Err, latticedb.ErrResourceLimit) ||
		results[1].Outcome != latticedb.OrderedUpdateCommitted || results[1].CommitID != 3 {
		t.Fatalf("results=%+v handlers=%d suffix=%d err=%v", results, handlerCalls, suffixCalls, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = latticedb.Open(path, latticedb.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	if err := db.View(func(tx *latticedb.Tx) error {
		node, err := tx.GetNode(seedID)
		if err != nil || node == nil || node.Properties["payload"] != seed {
			t.Fatalf("seed after reopen = %#v, %v", node, err)
		}
		for _, receipt := range []struct{ key, value string }{
			{"receipt/savepoint-rejected", "recorded"},
			{"receipt/savepoint-suffix", "applied"},
		} {
			value, found, err := tx.GetAppMetadata([]byte(receipt.key))
			if err != nil || !found || string(value) != receipt.value {
				t.Fatalf("receipt %q = %q found=%t err=%v", receipt.key, value, found, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedUpdateItemsHandlerConstraintFailureAbortsGroup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-items-constraint")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	if err := db.Update(func(tx *latticedb.Tx) error {
		return tx.CreateGraphConstraint(latticedb.GraphConstraint{
			Name: "required-value", Label: "Required", Property: "value", Kind: latticedb.ConstraintRequired,
		})
	}); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("rejected item")
	var prefixID uint64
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
				_, err := tx.CreateNode(latticedb.CreateNodeOptions{Labels: []string{"Required"}})
				return err
			},
		},
		{Apply: func(*latticedb.Tx) error { suffixCalls++; return nil }},
	})
	if !errors.Is(err, latticedb.ErrOrderedUpdateRejected) || handlerCalls != 1 || suffixCalls != 0 {
		t.Fatalf("results=%+v handlers=%d suffix=%d err=%v", results, handlerCalls, suffixCalls, err)
	}
	if len(results) != 3 {
		t.Fatalf("results=%+v", results)
	}
	for i, result := range results {
		if result.Outcome != latticedb.OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("result %d = %+v", i, result)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = latticedb.Open(path, latticedb.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *latticedb.Tx) error {
		node, err := tx.GetNode(prefixID)
		if err != nil || node != nil {
			t.Fatalf("prefix after aborted group = %#v, %v", node, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
