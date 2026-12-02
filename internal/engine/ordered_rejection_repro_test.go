package engine_test

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestOrderedUpdatePostCallbackResourceRejectionReproduction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered-rejection")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	seed := strings.Repeat("x", int(latticedb.OrderedUpdateSavepointBytes))
	var rejectedID uint64
	if err := db.Update(func(tx *latticedb.Tx) error {
		node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"payload": seed}})
		rejectedID = node.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}

	var rejectedCallbackRan, laterCallbackRan bool
	var laterID uint64
	results, err := db.OrderedUpdate([]func(*latticedb.Tx) error{
		func(tx *latticedb.Tx) error {
			rejectedCallbackRan = true
			return tx.SetProperty(rejectedID, "payload", "replacement")
		},
		func(tx *latticedb.Tx) error {
			laterCallbackRan = true
			node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"marker": "later"}})
			laterID = node.ID
			return err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !rejectedCallbackRan || !laterCallbackRan {
		t.Fatalf("callbacks ran: rejected=%t later=%t", rejectedCallbackRan, laterCallbackRan)
	}
	if len(results) != 2 || !results[0].Evaluated || results[0].Outcome != latticedb.OrderedUpdateRejected || results[0].CommitID != 0 || !errors.Is(results[0].Err, latticedb.ErrResourceLimit) || !results[1].Evaluated || results[1].Outcome != latticedb.OrderedUpdateCommitted || results[1].CommitID != 2 {
		t.Fatalf("ordered results = %+v", results)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := latticedb.Open(path, latticedb.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(func(tx *latticedb.Tx) error {
		rejected, err := tx.GetNode(rejectedID)
		if err != nil || rejected == nil || rejected.Properties["payload"] != seed {
			t.Fatalf("rejected callback state = %#v, %v", rejected, err)
		}
		later, err := tx.GetNode(laterID)
		if err != nil || later == nil || later.Properties["marker"] != "later" {
			t.Fatalf("later callback state = %#v, %v", later, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
