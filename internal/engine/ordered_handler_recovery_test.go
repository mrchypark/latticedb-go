package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestOrderedUpdateItemsHandlerUnknownPhysicalOutcomeRecoversAtomically(t *testing.T) {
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
			root := t.TempDir()
			path := filepath.Join(root, "source")
			archive := filepath.Join(root, "archive")
			db, err := Open(path, OpenOptions{Create: true, PageStorage: true, BackupDirectory: archive})
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected physical outcome")
			db.pageCommit = func(write *pagestore.Tx) error { return tc.commit(write, injected) }

			var prefixID, rejectedID, suffixID uint64
			applyCalls := make([]int, 3)
			handlerCalls := 0
			rejection := errors.New("reject command")
			results, err := db.OrderedUpdateItemsContext(context.Background(), []OrderedUpdateItem{
				{Apply: func(tx *Tx) error {
					applyCalls[0]++
					node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Prefix"}})
					prefixID = node.ID
					return err
				}},
				{Apply: func(tx *Tx) error {
					applyCalls[1]++
					node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Rejected"}})
					rejectedID = node.ID
					if err != nil {
						return err
					}
					return rejection
				}, OnReject: func(tx *Tx, cause error) error {
					handlerCalls++
					if !errors.Is(cause, rejection) {
						t.Fatalf("handler cause = %v", cause)
					}
					if node, err := tx.GetNode(prefixID); err != nil || node == nil {
						t.Fatalf("handler prefix = %#v, %v", node, err)
					}
					if node, err := tx.GetNode(rejectedID); err != nil || node != nil {
						t.Fatalf("handler rejected node = %#v, %v", node, err)
					}
					return tx.PutAppMetadata([]byte("receipt/rejected"), []byte("rejected"))
				}},
				{Apply: func(tx *Tx) error {
					applyCalls[2]++
					receipt, found, err := tx.GetAppMetadata([]byte("receipt/rejected"))
					if err != nil || !found || string(receipt) != "rejected" {
						t.Fatalf("suffix receipt = %q found=%t err=%v", receipt, found, err)
					}
					node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Suffix"}})
					suffixID = node.ID
					return err
				}},
			})
			if !errors.Is(err, ErrCommitOutcomeUnknown) || !errors.Is(err, injected) {
				t.Fatalf("ordered item error = %v", err)
			}
			if handlerCalls != 1 || applyCalls[0] != 1 || applyCalls[1] != 1 || applyCalls[2] != 1 {
				t.Fatalf("handler calls=%d apply calls=%v", handlerCalls, applyCalls)
			}
			assertOrderedHandlerRecoveryUnsettled(t, results)
			if _, beginErr := db.Begin(false); !errors.Is(beginErr, ErrRecoveryRequired) {
				t.Fatalf("begin after unknown outcome = %v, want recovery required", beginErr)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := Open(path, OpenOptions{PageStorage: true, BackupDirectory: archive})
			if err != nil {
				t.Fatal(err)
			}
			assertOrderedHandlerRecoveryState(t, reopened, prefixID, rejectedID, suffixID, tc.committed)
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
			if handlerCalls != 1 || applyCalls[0] != 1 || applyCalls[1] != 1 || applyCalls[2] != 1 {
				t.Fatalf("callbacks replayed during recovery: handler=%d applies=%v", handlerCalls, applyCalls)
			}

			if tc.committed {
				handlerCommitID := uint64(2)
				destination := filepath.Join(root, "handler-restore")
				if restored, err := RestoreBackup(context.Background(), archive, destination, BackupRestoreOptions{CommitID: &handlerCommitID}); err != nil || restored.CommitID != handlerCommitID {
					t.Fatalf("restore handler commit = %+v, %v", restored, err)
				}
				restored, err := Open(destination, OpenOptions{PageStorage: true})
				if err != nil {
					t.Fatal(err)
				}
				if restored.commitID != handlerCommitID {
					t.Fatalf("restored handler commit ID=%d, want %d", restored.commitID, handlerCommitID)
				}
				if err := restored.View(func(tx *Tx) error {
					receipt, found, err := tx.GetAppMetadata([]byte("receipt/rejected"))
					if err != nil || !found || string(receipt) != "rejected" {
						t.Fatalf("restored handler receipt = %q found=%t err=%v", receipt, found, err)
					}
					prefix, err := tx.GetNode(prefixID)
					if err != nil || prefix == nil {
						t.Fatalf("restored handler prefix = %#v, %v", prefix, err)
					}
					rejected, err := tx.GetNode(rejectedID)
					if err != nil || rejected != nil {
						t.Fatalf("restored rejected node = %#v, %v", rejected, err)
					}
					suffix, err := tx.GetNode(suffixID)
					if err != nil || suffix != nil {
						t.Fatalf("restored suffix = %#v, %v", suffix, err)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := restored.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func assertOrderedHandlerRecoveryUnsettled(t *testing.T, results []OrderedUpdateResult) {
	t.Helper()
	if len(results) != 3 {
		t.Fatalf("result count=%d, want 3", len(results))
	}
	for i, result := range results {
		if !result.Evaluated || result.Outcome != OrderedUpdateUnsettled || result.CommitID != 0 {
			t.Fatalf("result %d = %+v, want evaluated unsettled without commit ID", i, result)
		}
	}
}

func assertOrderedHandlerRecoveryState(t *testing.T, db *DB, prefixID, rejectedID, suffixID uint64, committed bool) {
	t.Helper()
	wantCommitID := uint64(0)
	if committed {
		wantCommitID = 3
	}
	if db.commitID != wantCommitID {
		t.Fatalf("recovered commit ID=%d, want %d", db.commitID, wantCommitID)
	}
	if err := db.View(func(tx *Tx) error {
		for _, check := range []struct {
			id   uint64
			want bool
		}{
			{prefixID, committed},
			{rejectedID, false},
			{suffixID, committed},
		} {
			node, err := tx.GetNode(check.id)
			if err != nil || (node != nil) != check.want {
				t.Fatalf("node %d = %#v, %v; want present=%t", check.id, node, err, check.want)
			}
		}
		receipt, found, err := tx.GetAppMetadata([]byte("receipt/rejected"))
		if err != nil || found != committed || found && string(receipt) != "rejected" {
			t.Fatalf("receipt = %q found=%t err=%v; want committed=%t", receipt, found, err, committed)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
