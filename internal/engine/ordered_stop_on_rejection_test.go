package engine_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestOrderedUpdateStopOnRejectionAbortsCallbackErrorAndAllowsSafeReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stop-callback")
	db := openStopOnRejectionDB(t, path, true)
	cause := errors.New("reject command")
	var prefixID, suffixID uint64
	prefixRuns, rejectionRuns, suffixRuns := 0, 0, 0
	results, err := db.OrderedUpdateStopOnRejection([]func(*latticedb.Tx) error{
		func(tx *latticedb.Tx) error {
			prefixRuns++
			if err := createStopStep(tx, "prefix", &prefixID); err != nil {
				return err
			}
			return tx.PutAppMetadata([]byte("receipt/prefix"), []byte("applied"))
		},
		func(*latticedb.Tx) error { rejectionRuns++; return cause },
		func(tx *latticedb.Tx) error {
			suffixRuns++
			return createStopStep(tx, "suffix", &suffixID)
		},
	})
	assertStopped(t, results, err, cause, []bool{true, true, false})
	if prefixRuns != 1 || rejectionRuns != 1 || suffixRuns != 0 {
		t.Fatalf("callback runs = prefix:%d rejection:%d suffix:%d", prefixRuns, rejectionRuns, suffixRuns)
	}
	closeStopDB(t, db)

	db = openStopOnRejectionDB(t, path, false)
	assertStopEffects(t, db, prefixID, suffixID, false, false, false)
	applyStopReplay(t, db, &prefixID, &suffixID)
	closeStopDB(t, db)

	db = openStopOnRejectionDB(t, path, false)
	defer closeStopDB(t, db)
	assertStopEffects(t, db, prefixID, suffixID, true, true, true)
}

func TestOrderedUpdateStopOnRejectionAbortsPostCallbackResourceError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stop-resource")
	db := openStopOnRejectionDB(t, path, true)
	seed := strings.Repeat("x", int(latticedb.OrderedUpdateSavepointBytes))
	var seedID, prefixID, suffixID uint64
	if err := db.Update(func(tx *latticedb.Tx) error {
		if err := createStopStep(tx, "seed", &seedID); err != nil {
			return err
		}
		return tx.SetProperty(seedID, "payload", seed)
	}); err != nil {
		t.Fatal(err)
	}
	prefixRuns, rejectionRuns, suffixRuns := 0, 0, 0
	results, err := db.OrderedUpdateStopOnRejection([]func(*latticedb.Tx) error{
		func(tx *latticedb.Tx) error {
			prefixRuns++
			if err := createStopStep(tx, "prefix", &prefixID); err != nil {
				return err
			}
			return tx.PutAppMetadata([]byte("receipt/prefix"), []byte("applied"))
		},
		func(tx *latticedb.Tx) error {
			rejectionRuns++
			return tx.SetProperty(seedID, "payload", "replacement")
		},
		func(tx *latticedb.Tx) error {
			suffixRuns++
			return createStopStep(tx, "suffix", &suffixID)
		},
	})
	assertStopped(t, results, err, latticedb.ErrResourceLimit, []bool{true, true, false})
	if prefixRuns != 1 || rejectionRuns != 1 || suffixRuns != 0 {
		t.Fatalf("callback runs = prefix:%d rejection:%d suffix:%d", prefixRuns, rejectionRuns, suffixRuns)
	}
	closeStopDB(t, db)

	db = openStopOnRejectionDB(t, path, false)
	defer closeStopDB(t, db)
	assertStopEffects(t, db, prefixID, suffixID, false, false, false)
	if err := db.View(func(tx *latticedb.Tx) error {
		seedNode, err := tx.GetNode(seedID)
		if err != nil || seedNode == nil || seedNode.Properties["payload"] != seed {
			t.Fatalf("seed after rejected group = %#v, %v", seedNode, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedUpdateStopOnRejectionContextCancellationIsDistinct(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stop-cancel")
	db := openStopOnRejectionDB(t, path, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var prefixID, suffixID uint64
	prefixRuns, cancellationRuns, suffixRuns := 0, 0, 0
	results, err := db.OrderedUpdateStopOnRejectionContext(ctx, []func(*latticedb.Tx) error{
		func(tx *latticedb.Tx) error {
			prefixRuns++
			if err := createStopStep(tx, "prefix", &prefixID); err != nil {
				return err
			}
			return tx.PutAppMetadata([]byte("receipt/prefix"), []byte("applied"))
		},
		func(*latticedb.Tx) error { cancellationRuns++; cancel(); return nil },
		func(tx *latticedb.Tx) error {
			suffixRuns++
			return createStopStep(tx, "suffix", &suffixID)
		},
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, latticedb.ErrOrderedUpdateRejected) {
		t.Fatalf("cancellation error = %v", err)
	}
	assertUnsettled(t, results, []bool{true, true, false})
	if prefixRuns != 1 || cancellationRuns != 1 || suffixRuns != 0 {
		t.Fatalf("callback runs = prefix:%d cancellation:%d suffix:%d", prefixRuns, cancellationRuns, suffixRuns)
	}
	closeStopDB(t, db)

	db = openStopOnRejectionDB(t, path, false)
	defer closeStopDB(t, db)
	assertStopEffects(t, db, prefixID, suffixID, false, false, false)
}

func TestOrderedUpdateStopOnRejectionSuccessAndDuplicateReceipt(t *testing.T) {
	db := openStopOnRejectionDB(t, filepath.Join(t.TempDir(), "stop-success"), true)
	defer closeStopDB(t, db)
	var prefixID, suffixID uint64
	prefixRuns, suffixRuns := 0, 0
	results, err := db.OrderedUpdateStopOnRejection([]func(*latticedb.Tx) error{
		func(tx *latticedb.Tx) error {
			prefixRuns++
			if err := createStopStep(tx, "prefix", &prefixID); err != nil {
				return err
			}
			return tx.PutAppMetadata([]byte("receipt/prefix"), []byte("applied"))
		},
		func(tx *latticedb.Tx) error {
			suffixRuns++
			if err := createStopStep(tx, "suffix", &suffixID); err != nil {
				return err
			}
			return tx.PutAppMetadata([]byte("receipt/suffix"), []byte("applied"))
		},
	})
	if err != nil || len(results) != 2 || results[0].Outcome != latticedb.OrderedUpdateCommitted || results[1].Outcome != latticedb.OrderedUpdateCommitted || results[0].CommitID == 0 || results[1].CommitID != results[0].CommitID+1 {
		t.Fatalf("successful results = %+v, %v", results, err)
	}
	if prefixRuns != 1 || suffixRuns != 1 {
		t.Fatalf("successful callback runs = prefix:%d suffix:%d", prefixRuns, suffixRuns)
	}
	assertStopEffects(t, db, prefixID, suffixID, true, true, false)

	duplicate := errors.New("duplicate receipt")
	duplicateRuns, suffixRuns := 0, 0
	results, err = db.OrderedUpdateStopOnRejection([]func(*latticedb.Tx) error{
		func(tx *latticedb.Tx) error {
			duplicateRuns++
			if _, found, err := tx.GetAppMetadata([]byte("receipt/prefix")); err != nil {
				return err
			} else if found {
				return duplicate
			}
			return nil
		},
		func(*latticedb.Tx) error { suffixRuns++; return nil },
	})
	assertStopped(t, results, err, duplicate, []bool{true, false})
	if duplicateRuns != 1 || suffixRuns != 0 {
		t.Fatalf("duplicate callback runs = rejection:%d suffix:%d", duplicateRuns, suffixRuns)
	}
	assertStopEffects(t, db, prefixID, suffixID, true, true, false)
}

func openStopOnRejectionDB(t *testing.T, path string, create bool) *latticedb.DB {
	t.Helper()
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: create})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func closeStopDB(t *testing.T, db *latticedb.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func createStopStep(tx *latticedb.Tx, name string, id *uint64) error {
	node, err := tx.CreateNode(latticedb.CreateNodeOptions{Properties: map[string]latticedb.Value{"step": name}})
	*id = node.ID
	return err
}

func applyStopReplay(t *testing.T, db *latticedb.DB, prefixID, suffixID *uint64) {
	t.Helper()
	if err := db.Update(func(tx *latticedb.Tx) error {
		if err := createStopStep(tx, "prefix", prefixID); err != nil {
			return err
		}
		return tx.PutAppMetadata([]byte("receipt/prefix"), []byte("applied"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *latticedb.Tx) error {
		return tx.PutAppMetadata([]byte("receipt/rejection"), []byte("recorded"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *latticedb.Tx) error { return createStopStep(tx, "suffix", suffixID) }); err != nil {
		t.Fatal(err)
	}
}

func assertStopped(t *testing.T, results []latticedb.OrderedUpdateResult, err, cause error, evaluated []bool) {
	t.Helper()
	if !errors.Is(err, latticedb.ErrOrderedUpdateRejected) {
		t.Fatalf("stop error = %v, want rejection sentinel", err)
	}
	assertUnsettled(t, results, evaluated)
	for i, result := range results {
		if errors.Is(result.Err, cause) {
			return
		}
		if i == len(results)-1 {
			t.Fatalf("results = %+v, missing cause %v", results, cause)
		}
	}
}

func assertUnsettled(t *testing.T, results []latticedb.OrderedUpdateResult, evaluated []bool) {
	t.Helper()
	if len(results) != len(evaluated) {
		t.Fatalf("result count = %d, want %d", len(results), len(evaluated))
	}
	for i, result := range results {
		if result.Evaluated != evaluated[i] || result.Outcome != latticedb.OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("result %d = %+v, want evaluated=%t unsettled without commit ID", i, result, evaluated[i])
		}
	}
}

func assertStopEffects(t *testing.T, db *latticedb.DB, prefixID, suffixID uint64, wantPrefix, wantSuffix, wantRejectionReceipt bool) {
	t.Helper()
	if err := db.View(func(tx *latticedb.Tx) error {
		for _, test := range []struct {
			id   uint64
			want bool
		}{
			{prefixID, wantPrefix},
			{suffixID, wantSuffix},
		} {
			if test.id == 0 && !test.want {
				continue
			}
			node, err := tx.GetNode(test.id)
			if err != nil || (node != nil) != test.want {
				t.Fatalf("node %d = %#v, %v; want present=%t", test.id, node, err, test.want)
			}
		}
		receipt, found, err := tx.GetAppMetadata([]byte("receipt/prefix"))
		if err != nil || found != wantPrefix || found && string(receipt) != "applied" {
			t.Fatalf("prefix receipt = %q, found=%t, err=%v; want present=%t", receipt, found, err, wantPrefix)
		}
		receipt, found, err = tx.GetAppMetadata([]byte("receipt/rejection"))
		if err != nil || found != wantRejectionReceipt || found && string(receipt) != "recorded" {
			t.Fatalf("rejection receipt = %q, found=%t, err=%v; want present=%t", receipt, found, err, wantRejectionReceipt)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
