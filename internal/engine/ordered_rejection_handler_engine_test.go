package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestOrderedItemsHandlerCommitsReceiptAndSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	archive := filepath.Join(t.TempDir(), "archive")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New("rejected")
	var prefix, rejected, suffix uint64
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{
		{Apply: func(tx *Tx) error {
			n, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Prefix"}})
			prefix = n.ID
			return err
		}},
		{Apply: func(tx *Tx) error {
			n, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Rejected"}})
			rejected = n.ID
			if err != nil {
				return err
			}
			return cause
		}, OnReject: func(tx *Tx, got error) error {
			if got != cause {
				t.Fatalf("handler cause = %v", got)
			}
			if ok, err := tx.NodeExists(prefix); err != nil || !ok {
				t.Fatalf("prefix visible = %t, %v", ok, err)
			}
			if ok, err := tx.NodeExists(rejected); err != nil || ok {
				t.Fatalf("rejected visible = %t, %v", ok, err)
			}
			return tx.PutAppMetadata([]byte("receipt"), []byte("rejected"))
		}},
		{Apply: func(tx *Tx) error {
			v, ok, err := tx.GetAppMetadata([]byte("receipt"))
			if err != nil || !ok || string(v) != "rejected" {
				t.Fatalf("receipt = %q, %t, %v", v, ok, err)
			}
			n, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Suffix"}})
			suffix = n.ID
			return err
		}},
	})
	if err != nil || len(results) != 3 || results[0].Outcome != OrderedUpdateCommitted || results[0].CommitID != 1 || results[1].Outcome != OrderedUpdateRejected || results[1].Err != cause || results[1].CommitID != 0 || results[2].Outcome != OrderedUpdateCommitted || results[2].CommitID != 3 {
		t.Fatalf("results=%+v err=%v", results, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true, BackupDirectory: archive})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.commitID != 3 {
		t.Fatalf("reopened commit=%d", db.commitID)
	}
	if err := db.View(func(tx *Tx) error {
		for id, want := range map[uint64]bool{prefix: true, rejected: false, suffix: true} {
			got, err := tx.NodeExists(id)
			if err != nil || got != want {
				t.Fatalf("node %d=%t err=%v", id, got, err)
			}
		}
		v, ok, err := tx.GetAppMetadata([]byte("receipt"))
		if err != nil || !ok || string(v) != "rejected" {
			t.Fatalf("receipt=%q %t %v", v, ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{1, 2, 3} {
		target := filepath.Join(t.TempDir(), "restore")
		if got, err := RestoreBackup(context.Background(), archive, target, BackupRestoreOptions{CommitID: &id}); err != nil || got.CommitID != id {
			t.Fatalf("restore %d = %+v, %v", id, got, err)
		}
		restored, err := Open(target, OpenOptions{PageStorage: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := restored.View(func(tx *Tx) error {
			value, found, err := tx.GetAppMetadata([]byte("receipt"))
			if err != nil || found != (id >= 2) || found && string(value) != "rejected" {
				t.Fatalf("restore %d receipt=%q found=%t err=%v", id, value, found, err)
			}
			present, err := tx.NodeExists(suffix)
			if err != nil || present != (id >= 3) {
				t.Fatalf("restore %d suffix=%t err=%v", id, present, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := restored.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOrderedItemsHandlerPageLimitAbortsPrefix(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	large := strings.Repeat("x", int(OrderedUpdateSavepointBytes))
	var seed uint64
	if err := db.Update(func(tx *Tx) error {
		n, err := tx.CreateNode(CreateNodeOptions{Properties: map[string]any{"payload": large}})
		seed = n.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("rejected")
	called := false
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{
		{Apply: func(tx *Tx) error { _, err := tx.CreateNode(CreateNodeOptions{}); return err }},
		{Apply: func(*Tx) error { return cause }, OnReject: func(tx *Tx, _ error) error { return tx.SetProperty(seed, "payload", "changed") }},
		{Apply: func(*Tx) error { called = true; return nil }},
	})
	if !errors.Is(err, ErrOrderedUpdateRejected) || called || db.commitID != 1 || results[1].Err != cause {
		t.Fatalf("results=%+v called=%t commit=%d err=%v", results, called, db.commitID, err)
	}
	for _, r := range results {
		if r.Outcome != OrderedUpdateUnsettled || r.CommitID != 0 {
			t.Fatalf("results=%+v", results)
		}
	}
}

func TestOrderedItemsHandlerAbortRollbackFailureFences(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	injected := errors.New("rollback failure")
	db.pageRollback = func(tx *pagestore.Tx) error {
		if err := tx.Rollback(); err != nil {
			return err
		}
		return injected
	}
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{{Apply: func(*Tx) error { return errors.New("rejected") }, OnReject: func(*Tx, error) error { return errors.New("handler failed") }}})
	if !errors.Is(err, ErrRecoveryRequired) || errors.Is(err, ErrOrderedUpdateRejected) || !errors.Is(err, injected) || results[0].Outcome != OrderedUpdateUnsettled {
		t.Fatalf("results=%+v err=%v", results, err)
	}
	if tx, err := db.Begin(false); !errors.Is(err, ErrRecoveryRequired) {
		if tx != nil {
			_ = tx.Rollback()
		}
		t.Fatalf("database not fenced: %v", err)
	}
}

func TestOrderedItemsHandlerApplicationIOErrorDoesNotEscape(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cause := errors.New("rejected")
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{{
		Apply:    func(*Tx) error { return cause },
		OnReject: func(*Tx, error) error { return errors.Join(syscall.EIO, ErrOrderedUpdateRejected) },
	}})
	if errors.Is(err, syscall.EIO) || !errors.Is(err, ErrOrderedUpdateRejected) || results[0].Err != cause || results[0].Outcome != OrderedUpdateUnsettled {
		t.Fatalf("results=%+v err=%v", results, err)
	}
}

func TestOrderedItemsHandlerPreparationStorageFailureIsGroupFatal(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var id uint64
	if err := db.Update(func(tx *Tx) error { n, err := tx.CreateNode(CreateNodeOptions{}); id = n.ID; return err }); err != nil {
		t.Fatal(err)
	}
	called := false
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{
		{Apply: func(*Tx) error { return errors.New("rejected") }, OnReject: func(tx *Tx, _ error) error {
			if err := tx.SetProperty(id, "value", int64(1)); err != nil {
				return err
			}
			return tx.base.PageBase.Tx.Rollback()
		}},
		{Apply: func(*Tx) error { called = true; return nil }},
	})
	if !errors.Is(err, pagestore.ErrClosed) || errors.Is(err, ErrOrderedUpdateRejected) || called || results[0].Outcome != OrderedUpdateUnsettled {
		t.Fatalf("results=%+v called=%t err=%v", results, called, err)
	}
}

func TestOrderedItemsAllHandlersAndNilApply(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	calls := 0
	commits := 0
	db.pageCommit = func(tx *pagestore.Tx) error { commits++; return tx.Commit() }
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{{OnReject: func(tx *Tx, cause error) error {
		calls++
		if cause == nil {
			t.Fatal("nil rejection cause")
		}
		return tx.PutAppMetadata([]byte("receipt"), []byte("yes"))
	}}})
	if err != nil || calls != 1 || commits != 1 || len(results) != 1 || results[0].Evaluated || results[0].Outcome != OrderedUpdateRejected || results[0].CommitID != 0 || db.commitID != 1 {
		t.Fatalf("results=%+v calls=%d physical=%d commit=%d err=%v", results, calls, commits, db.commitID, err)
	}
}

func TestOrderedItemsPostApplyFailureHandlerSeesCleanPrefix(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var seed uint64
	large := strings.Repeat("x", int(OrderedUpdateSavepointBytes))
	if err := db.Update(func(tx *Tx) error {
		n, err := tx.CreateNode(CreateNodeOptions{Properties: map[string]any{"payload": large}})
		seed = n.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{{Apply: func(tx *Tx) error { return tx.SetProperty(seed, "payload", "changed") }, OnReject: func(tx *Tx, cause error) error {
		if !errors.Is(cause, ErrResourceLimit) {
			t.Fatalf("cause=%v", cause)
		}
		n, err := tx.GetNode(seed)
		if err != nil || n.Properties["payload"] != large {
			t.Fatalf("handler sees modified seed: %v", err)
		}
		return tx.PutAppMetadata([]byte("receipt"), []byte("ok"))
	}}})
	if err != nil || results[0].Outcome != OrderedUpdateRejected || !errors.Is(results[0].Err, ErrResourceLimit) || db.commitID != 2 {
		t.Fatalf("results=%+v err=%v commit=%d", results, err, db.commitID)
	}
}

func TestOrderedItemsHandlerFailureAbortsGroup(t *testing.T) {
	for _, mode := range []string{"nil handler", "handler error", "handler cancellation", "I/O failure"} {
		t.Run(mode, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cause := errors.New("apply rejection")
			suffix := false
			handler := false
			item := OrderedUpdateItem{Apply: func(*Tx) error {
				if mode == "I/O failure" {
					return syscall.EIO
				}
				return cause
			}}
			if mode != "nil handler" {
				item.OnReject = func(tx *Tx, got error) error {
					handler = true
					if err := tx.PutAppMetadata([]byte("partial"), []byte("x")); err != nil {
						return err
					}
					if mode == "handler cancellation" {
						cancel()
						return nil
					}
					return errors.Join(ErrOrderedUpdateRejected, ErrCommitOutcomeUnknown)
				}
			}
			results, err := db.OrderedUpdateItemsContext(ctx, []OrderedUpdateItem{{Apply: func(tx *Tx) error { _, e := tx.CreateNode(CreateNodeOptions{}); return e }}, item, {Apply: func(*Tx) error { suffix = true; return nil }}})
			if err == nil || suffix || len(results) != 3 || results[2].Evaluated || db.commitID != 0 {
				t.Fatalf("results=%+v suffix=%t commit=%d err=%v", results, suffix, db.commitID, err)
			}
			for _, r := range results {
				if r.Outcome != OrderedUpdateUnsettled || r.CommitID != 0 {
					t.Fatalf("results=%+v", results)
				}
			}
			if mode == "handler cancellation" {
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrOrderedUpdateRejected) {
					t.Fatalf("err=%v", err)
				}
			} else if !errors.Is(err, ErrOrderedUpdateRejected) || errors.Is(err, ErrCommitOutcomeUnknown) || errors.Is(err, cause) || !strings.Contains(err.Error(), "ordered item 1") {
				t.Fatalf("err=%v", err)
			} else if mode == "nil handler" && !strings.Contains(err.Error(), "apply rejection") || mode == "handler error" && !strings.Contains(err.Error(), "rejection handler") {
				t.Fatalf("missing failure phase: %v", err)
			}
			if mode == "I/O failure" && (!handler || errors.Is(err, syscall.EIO) || !errors.Is(results[1].Err, syscall.EIO)) {
				t.Fatalf("handler=%t results=%+v err=%v", handler, results, err)
			}
		})
	}
}

func TestOrderedItemsApplicationErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"canceled", context.Canceled},
		{"unknown commit", ErrCommitOutcomeUnknown},
		{"path error", &os.PathError{Op: "open", Path: "application", Err: syscall.EIO}},
	} {
		for _, phase := range []string{"apply", "handler"} {
			t.Run(tc.name+"/"+phase, func(t *testing.T) {
				db, err := Open(filepath.Join(t.TempDir(), "db"), OpenOptions{Create: true, PageStorage: true})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				original := errors.New("original apply rejection")
				handlerCalls, suffixCalls := 0, 0
				item := OrderedUpdateItem{Apply: func(*Tx) error {
					if phase == "apply" {
						return tc.cause
					}
					return original
				}, OnReject: func(tx *Tx, got error) error {
					handlerCalls++
					if phase == "apply" {
						if got != tc.cause {
							t.Fatalf("cause=%v", got)
						}
						return tx.PutAppMetadata([]byte("receipt"), []byte("ok"))
					}
					if got != original {
						t.Fatalf("cause=%v", got)
					}
					return tc.cause
				}}
				results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{item, {Apply: func(*Tx) error { suffixCalls++; return nil }}})
				if phase == "apply" {
					if err != nil || handlerCalls != 1 || suffixCalls != 1 || results[0].Outcome != OrderedUpdateRejected || results[0].Err != tc.cause || results[1].Outcome != OrderedUpdateCommitted {
						t.Fatalf("results=%+v handler=%d suffix=%d err=%v", results, handlerCalls, suffixCalls, err)
					}
				} else if !errors.Is(err, ErrOrderedUpdateRejected) || errors.Is(err, tc.cause) || handlerCalls != 1 || suffixCalls != 0 || results[0].Err != original || results[0].Outcome != OrderedUpdateUnsettled {
					t.Fatalf("results=%+v handler=%d suffix=%d err=%v", results, handlerCalls, suffixCalls, err)
				}
			})
		}
	}
}
