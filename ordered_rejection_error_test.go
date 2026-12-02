package latticedb_test

import (
	"errors"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestOrderedStopSeparatesCallbackErrorFromGroupOutcome(t *testing.T) {
	db, err := latticedb.Open(t.TempDir(), latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	called := false
	results, err := db.OrderedUpdateStopOnRejection([]func(*latticedb.Tx) error{
		func(*latticedb.Tx) error { return latticedb.ErrCommitOutcomeUnknown },
		func(*latticedb.Tx) error { called = true; return nil },
	})
	if !errors.Is(err, latticedb.ErrOrderedUpdateRejected) || errors.Is(err, latticedb.ErrCommitOutcomeUnknown) {
		t.Fatalf("group error = %v", err)
	}
	if called || len(results) != 2 || !errors.Is(results[0].Err, latticedb.ErrCommitOutcomeUnknown) || results[0].Outcome != latticedb.OrderedUpdateUnsettled || results[1].Evaluated {
		t.Fatalf("results = %+v, suffix called = %v", results, called)
	}
}
