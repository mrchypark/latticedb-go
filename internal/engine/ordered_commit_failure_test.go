package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestOrderedPageRunnerPhysicalCommitOutcomeUnknownRecovery(t *testing.T) {
	for _, test := range []struct {
		name      string
		commit    func(*pagestore.Tx, error) error
		commitID  uint64
		committed bool
	}{
		{
			name: "aborted",
			commit: func(_ *pagestore.Tx, injected error) error {
				return injected
			},
		},
		{
			name: "committed but reported error",
			commit: func(write *pagestore.Tx, injected error) error {
				if err := write.Commit(); err != nil {
					return err
				}
				return injected
			},
			commitID:  2,
			committed: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "source")
			db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected physical commit outcome")
			db.pageCommit = func(write *pagestore.Tx) error { return test.commit(write, injected) }

			parent, err := db.Begin(false)
			if err != nil {
				t.Fatal(err)
			}
			var ids [2]uint64
			results, err := parent.commitOrderedPages(context.Background(), []func(*Tx) error{
				func(child *Tx) error {
					node, err := child.CreateNode(CreateNodeOptions{})
					ids[0] = node.ID
					return err
				},
				func(child *Tx) error {
					node, err := child.CreateNode(CreateNodeOptions{})
					ids[1] = node.ID
					return err
				},
			}, 1<<20)
			if !errors.Is(err, ErrCommitOutcomeUnknown) || !errors.Is(err, injected) {
				t.Fatalf("commit error = %v, want unknown outcome with injected cause", err)
			}
			if len(results) != len(ids) {
				t.Fatalf("result count = %d, want %d", len(results), len(ids))
			}
			for i, result := range results {
				if result.state != orderedPageUnsettled || !result.evaluated || result.commitID != 0 {
					t.Fatalf("result %d = %+v, want evaluated unsettled result without commit ID", i, result)
				}
			}
			if err := parent.Rollback(); err != nil {
				t.Fatal(err)
			}
			for _, readOnly := range []bool{true, false} {
				if tx, err := db.Begin(readOnly); !errors.Is(err, ErrRecoveryRequired) {
					if tx != nil {
						_ = tx.Rollback()
					}
					t.Fatalf("Begin(readOnly=%v) error = %v, want ErrRecoveryRequired", readOnly, err)
				}
			}
			if err := db.Checkpoint(); !errors.Is(err, ErrRecoveryRequired) {
				t.Fatalf("Checkpoint error = %v, want ErrRecoveryRequired", err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := Open(path, OpenOptions{PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if reopened.commitID != test.commitID {
				t.Fatalf("reopened commit=%d, want %d", reopened.commitID, test.commitID)
			}
			feed, err := reopened.ReadStream(changeStreamName, 0, 10, 0)
			if err != nil {
				t.Fatal(err)
			}
			wantReceipts := 0
			if test.committed {
				wantReceipts = len(ids)
			}
			if len(feed) != wantReceipts {
				t.Fatalf("changefeed count = %d, want %d", len(feed), wantReceipts)
			}
			for i, receipt := range feed {
				payload, ok := receipt.Payload.(map[string]any)
				if !ok || receipt.Sequence != uint64(i+1) || receipt.Kind != "node.insert" || payload["node_id"] != int64(ids[i]) {
					t.Fatalf("receipt %d = %#v, want node.insert for child %d", i, receipt, ids[i])
				}
			}
			for i := range ids {
				node, err := reopened.graph.ReadNode(ids[i])
				if err != nil || (node != nil) != test.committed {
					t.Fatalf("reopened child %d = %v, %v; committed=%v", i, node, err, test.committed)
				}
			}
		})
	}
}
