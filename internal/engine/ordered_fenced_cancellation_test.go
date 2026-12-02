package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/store"
)

func TestOrderedLegacyFenceDoesNotLeakCallbackSentinel(t *testing.T) {
	db := newOrderedFenceTestDB(t)
	results, err := db.OrderedUpdateContext(context.Background(), []func(*Tx) error{func(tx *Tx) error {
		if _, err := tx.CreateNode(CreateNodeOptions{}); err == nil {
			t.Fatal("ID reservation unexpectedly succeeded")
		}
		return ErrOrderedUpdateRejected
	}})
	if !errors.Is(err, ErrRecoveryRequired) || errors.Is(err, ErrOrderedUpdateRejected) || len(results) != 1 || results[0].Err != ErrOrderedUpdateRejected || results[0].Outcome != OrderedUpdateUnsettled {
		t.Fatalf("results=%+v error=%v", results, err)
	}
}

func TestOrderedFenceVisibleWithCallbackCancellation(t *testing.T) {
	for _, mode := range []string{"legacy", "strict", "item apply", "item handler"} {
		t.Run(mode, func(t *testing.T) {
			db := newOrderedFenceTestDB(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cause := errors.New("apply rejection")
			callbackCause := errors.Join(ErrOrderedUpdateRejected, ErrCommitOutcomeUnknown)
			trigger := func(tx *Tx) error {
				if _, err := tx.CreateNode(CreateNodeOptions{}); err == nil {
					t.Fatal("ID reservation unexpectedly succeeded")
				}
				cancel()
				return callbackCause
			}
			var results []OrderedUpdateResult
			var err error
			suffix := false
			switch mode {
			case "legacy":
				results, err = db.OrderedUpdateContext(ctx, []func(*Tx) error{trigger, func(*Tx) error { suffix = true; return nil }})
			case "strict":
				results, err = db.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{trigger, func(*Tx) error { suffix = true; return nil }})
			case "item apply":
				results, err = db.OrderedUpdateItemsContext(ctx, []OrderedUpdateItem{{Apply: trigger, OnReject: func(*Tx, error) error { t.Fatal("handler invoked after fence"); return nil }}, {Apply: func(*Tx) error { suffix = true; return nil }}})
			case "item handler":
				results, err = db.OrderedUpdateItemsContext(ctx, []OrderedUpdateItem{{Apply: func(*Tx) error { return cause }, OnReject: func(tx *Tx, _ error) error { return trigger(tx) }}, {Apply: func(*Tx) error { suffix = true; return nil }}})
			}
			if !errors.Is(err, ErrRecoveryRequired) || !errors.Is(err, context.Canceled) || errors.Is(err, ErrOrderedUpdateRejected) || errors.Is(err, ErrCommitOutcomeUnknown) || suffix {
				t.Fatalf("results=%+v suffix=%t error=%v", results, suffix, err)
			}
			if len(results) != 2 || !results[0].Evaluated || results[0].Outcome != OrderedUpdateUnsettled || results[0].CommitID != 0 || results[1].Evaluated || results[1].Outcome != OrderedUpdateUnsettled {
				t.Fatalf("results=%+v", results)
			}
			if mode == "item handler" && results[0].Err != cause || mode != "item handler" && results[0].Err != callbackCause {
				t.Fatalf("item cause=%v", results[0].Err)
			}
			if tx, err := db.Begin(false); !errors.Is(err, ErrRecoveryRequired) {
				if tx != nil {
					_ = tx.Rollback()
				}
				t.Fatalf("database not fenced: %v", err)
			}
		})
	}
}

func newOrderedFenceTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	db.reservedNodeID = db.nextNodeID
	db.reserveIDs = func(store.DatabaseFiles, string, uint64, uint64) error {
		return errors.New("injected ID reservation failure")
	}
	return db
}
