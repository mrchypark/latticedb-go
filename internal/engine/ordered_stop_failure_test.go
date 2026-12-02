package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

const (
	orderedStopFailureCrashPathEnv   = "LATTICEDB_ORDERED_STOP_FAILURE_CRASH_PATH"
	orderedStopFailureCrashMarkerEnv = "LATTICEDB_ORDERED_STOP_FAILURE_CRASH_MARKER"
	orderedStopFailureCrashMarker    = 93
)

// TestOrderedStopFailureCrashChild exits after OrderedUpdateStopOnRejection
// returns. It deliberately does not close the database or write a receipt.
func TestOrderedStopFailureCrashChild(t *testing.T) {
	path := os.Getenv(orderedStopFailureCrashPathEnv)
	if path == "" {
		return
	}
	marker, err := strconv.Atoi(os.Getenv(orderedStopFailureCrashMarkerEnv))
	if err != nil {
		t.Fatal(err)
	}
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	rejection := errors.New("reject before application receipt")
	results, err := db.OrderedUpdateStopOnRejectionContext(context.Background(), []func(*Tx) error{
		func(tx *Tx) error {
			_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Prefix"}})
			return err
		},
		func(*Tx) error { return rejection },
	})
	if !errors.Is(err, ErrOrderedUpdateRejected) || len(results) != 2 ||
		!results[0].Evaluated || !results[1].Evaluated ||
		results[0].Outcome != OrderedUpdateUnsettled || results[1].Outcome != OrderedUpdateUnsettled ||
		!errors.Is(results[1].Err, rejection) {
		t.Fatalf("strict rejection results=%+v error=%v", results, err)
	}
	os.Exit(marker)
}

func TestOrderedUpdateStopOnRejectionCrashBeforeApplicationReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stop-rejection-crash")
	command := exec.Command(os.Args[0], "-test.run=^TestOrderedStopFailureCrashChild$")
	command.Env = append(os.Environ(),
		orderedStopFailureCrashPathEnv+"="+path,
		orderedStopFailureCrashMarkerEnv+"="+strconv.Itoa(orderedStopFailureCrashMarker),
	)
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("crash child exited cleanly, want marker %d\n%s", orderedStopFailureCrashMarker, output)
	}
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != orderedStopFailureCrashMarker {
		t.Fatalf("crash child error=%v exit=%v, want marker %d\n%s", err, exitErr, orderedStopFailureCrashMarker, output)
	}

	db, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if db.commitID != 0 {
		t.Fatalf("commit ID after crash=%d, want 0", db.commitID)
	}
	if err := db.View(func(tx *Tx) error {
		count, err := db.graph.NodeCount()
		if err != nil || count != 0 {
			t.Fatalf("node count after crash=%d, %v", count, err)
		}
		receipt, found, err := tx.GetAppMetadata([]byte("receipt/rejected"))
		if err != nil || found || receipt != nil {
			t.Fatalf("rejection receipt after crash=%q found=%t err=%v", receipt, found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var replayedPrefixID uint64
	if err := db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Prefix"}})
		if err == nil {
			replayedPrefixID = node.ID
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		prefix, err := tx.GetNode(replayedPrefixID)
		if err != nil || prefix == nil {
			return fmt.Errorf("replayed prefix = %#v, %w", prefix, err)
		}
		return tx.PutAppMetadata([]byte("receipt/rejected"), []byte("rejected"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(func(tx *Tx) error {
		prefix, err := tx.GetNode(replayedPrefixID)
		if err != nil || prefix == nil {
			t.Fatalf("replayed prefix after reopen=%#v, %v", prefix, err)
		}
		receipt, found, err := tx.GetAppMetadata([]byte("receipt/rejected"))
		if err != nil || !found || string(receipt) != "rejected" {
			t.Fatalf("replayed rejection receipt=%q found=%t err=%v", receipt, found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedUpdateStopOnRejectionRollsBackBeforePhysicalCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stop-before-commit")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	var physicalCommits int
	db.pageCommit = func(*pagestore.Tx) error {
		physicalCommits++
		return errors.New("physical commit must not run after rejection")
	}

	rejection := errors.New("reject second command")
	var prefixID uint64
	suffixRan := false
	results, err := db.OrderedUpdateStopOnRejectionContext(context.Background(), []func(*Tx) error{
		orderedStopFailureCommand("prefix", &prefixID, nil),
		func(*Tx) error { return rejection },
		func(*Tx) error {
			suffixRan = true
			return nil
		},
	})
	if !errors.Is(err, ErrOrderedUpdateRejected) {
		t.Fatalf("stop error = %v", err)
	}
	assertOrderedStopFailureUnsettled(t, results, []bool{true, true, false})
	if !errors.Is(results[1].Err, rejection) {
		t.Fatalf("rejected result = %+v, want cause %v", results[1], rejection)
	}
	if physicalCommits != 0 || suffixRan {
		t.Fatalf("physical commits=%d suffix ran=%t", physicalCommits, suffixRan)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertOrderedStopFailureRecovered(t, reopened, []uint64{prefixID}, []string{"prefix"}, false)
}

func TestOrderedUpdateStopOnRejectionRollbackFailureFences(t *testing.T) {
	for _, tc := range []struct {
		name     string
		callback func(context.CancelFunc) func(*Tx) error
	}{
		{
			name: "explicit rejection",
			callback: func(_ context.CancelFunc) func(*Tx) error {
				return func(*Tx) error { return errors.New("explicit rejection") }
			},
		},
		{
			name: "cancellation",
			callback: func(cancel context.CancelFunc) func(*Tx) error {
				return func(*Tx) error {
					cancel()
					return nil
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "rollback-failure"), OpenOptions{Create: true, PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected page rollback failure")
			db.pageRollback = func(write *pagestore.Tx) error {
				_ = write.Rollback()
				return injected
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			suffixRan := false
			results, err := db.OrderedUpdateStopOnRejectionContext(ctx, []func(*Tx) error{
				tc.callback(cancel),
				func(*Tx) error {
					suffixRan = true
					return nil
				},
			})
			if !errors.Is(err, ErrRecoveryRequired) || !errors.Is(err, injected) {
				t.Fatalf("rollback failure error = %v", err)
			}
			if errors.Is(err, ErrOrderedUpdateRejected) || suffixRan {
				t.Fatalf("rollback failure leaked rejection=%t suffix=%t error=%v", errors.Is(err, ErrOrderedUpdateRejected), suffixRan, err)
			}
			assertOrderedStopFailureUnsettled(t, results, []bool{true, false})
			if _, beginErr := db.Begin(false); !errors.Is(beginErr, ErrRecoveryRequired) {
				t.Fatalf("begin after rollback failure = %v, want recovery required", beginErr)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOrderedUpdateStopOnRejectionFencedCallbackDoesNotLeakSentinel(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "fenced-callback"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	suffixRan := false
	results, err := db.OrderedUpdateStopOnRejectionContext(context.Background(), []func(*Tx) error{
		func(*Tx) error {
			db.mu.Lock()
			db.recoveryRequired = true
			db.mu.Unlock()
			return ErrOrderedUpdateRejected
		},
		func(*Tx) error {
			suffixRan = true
			return nil
		},
	})
	if !errors.Is(err, ErrRecoveryRequired) || errors.Is(err, ErrOrderedUpdateRejected) {
		t.Fatalf("fenced callback error = %v", err)
	}
	if suffixRan {
		t.Fatal("suffix callback ran after database was fenced")
	}
	assertOrderedStopFailureUnsettled(t, results, []bool{true, false})
	if !errors.Is(results[0].Err, ErrOrderedUpdateRejected) {
		t.Fatalf("fenced item result = %+v, want item-local rejection sentinel", results[0])
	}
	if _, beginErr := db.Begin(false); !errors.Is(beginErr, ErrRecoveryRequired) {
		t.Fatalf("begin after fence = %v, want recovery required", beginErr)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedUpdateStopOnRejectionUnknownPhysicalOutcomeRecoversWithoutReplay(t *testing.T) {
	for _, tc := range []struct {
		name      string
		commit    func(*pagestore.Tx, error) error
		committed bool
	}{
		{
			name: "physical abort",
			commit: func(_ *pagestore.Tx, injected error) error {
				return injected
			},
		},
		{
			name: "commit succeeded but reported error",
			commit: func(write *pagestore.Tx, injected error) error {
				if err := write.Commit(); err != nil {
					return err
				}
				return injected
			},
			committed: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "unknown-physical-outcome")
			db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected physical outcome")
			db.pageCommit = func(write *pagestore.Tx) error { return tc.commit(write, injected) }

			ids := make([]uint64, 3)
			calls := make([]int, len(ids))
			callbacks := make([]func(*Tx) error, len(ids))
			for i, name := range []string{"prefix", "receipt", "suffix"} {
				i, name := i, name
				callbacks[i] = orderedStopFailureCommand(name, &ids[i], &calls[i])
			}
			results, err := db.OrderedUpdateStopOnRejectionContext(context.Background(), callbacks)
			if !errors.Is(err, ErrCommitOutcomeUnknown) || !errors.Is(err, injected) {
				t.Fatalf("ordered update error = %v", err)
			}
			assertOrderedStopFailureUnsettled(t, results, []bool{true, true, true})
			for i, calls := range calls {
				if calls != 1 {
					t.Fatalf("callback %d calls=%d, want 1", i, calls)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := Open(path, OpenOptions{PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			assertOrderedStopFailureRecovered(t, reopened, ids, []string{"prefix", "receipt", "suffix"}, tc.committed)
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			for i, calls := range calls {
				if calls != 1 {
					t.Fatalf("callback %d replayed after recovery: calls=%d", i, calls)
				}
			}
		})
	}
}

func orderedStopFailureCommand(name string, id *uint64, calls *int) func(*Tx) error {
	return func(tx *Tx) error {
		if calls != nil {
			*calls++
		}
		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Command"}})
		if err != nil {
			return err
		}
		*id = node.ID
		return tx.PutAppMetadata([]byte("receipt/"+name), []byte("applied"))
	}
}

func assertOrderedStopFailureUnsettled(t *testing.T, results []OrderedUpdateResult, evaluated []bool) {
	t.Helper()
	if len(results) != len(evaluated) {
		t.Fatalf("result count=%d, want %d", len(results), len(evaluated))
	}
	for i, result := range results {
		if result.Evaluated != evaluated[i] || result.Outcome != OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("result %d = %+v, want evaluated=%t unsettled without commit ID", i, result, evaluated[i])
		}
	}
}

func assertOrderedStopFailureRecovered(t *testing.T, db *DB, ids []uint64, receipts []string, committed bool) {
	t.Helper()
	wantCommitID := uint64(0)
	if committed {
		wantCommitID = uint64(len(ids))
	}
	if db.commitID != wantCommitID {
		t.Fatalf("recovered commit ID=%d, want %d", db.commitID, wantCommitID)
	}
	for _, id := range ids {
		node, err := db.graph.ReadNode(id)
		if err != nil || (node != nil) != committed {
			t.Fatalf("recovered node %d = %#v, %v; want committed=%t", id, node, err, committed)
		}
	}
	if err := db.View(func(tx *Tx) error {
		for _, receipt := range receipts {
			value, found, err := tx.GetAppMetadata([]byte("receipt/" + receipt))
			if err != nil || found != committed || found && string(value) != "applied" {
				t.Fatalf("recovered receipt %q = %q, found=%t, err=%v; want committed=%t", receipt, value, found, err, committed)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
