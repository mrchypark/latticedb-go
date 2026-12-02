package engine

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestOrderedPageRunnerPhysicalCommitCount(t *testing.T) {
	const logicalUpdates = 65
	const groupSize = 32

	for _, test := range []struct {
		name      string
		groupSize int
		want      int64
	}{
		{name: "individual", groupSize: 1, want: logicalUpdates},
		{name: "groups of 32", groupSize: groupSize, want: (logicalUpdates + groupSize - 1) / groupSize},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "page.db"), OpenOptions{Create: true, PageStorage: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			var commits atomic.Int64
			db.pageCommit = func(write *pagestore.Tx) error {
				commits.Add(1)
				return write.Commit()
			}
			for start := 0; start < logicalUpdates; start += test.groupSize {
				end := min(start+test.groupSize, logicalUpdates)
				if test.groupSize == 1 {
					if err := db.Update(func(tx *Tx) error {
						_, err := tx.CreateNode(CreateNodeOptions{})
						return err
					}); err != nil {
						t.Fatal(err)
					}
					continue
				}
				parent, err := db.Begin(false)
				if err != nil {
					t.Fatal(err)
				}
				callbacks := make([]func(*Tx) error, end-start)
				for i := range callbacks {
					callbacks[i] = func(child *Tx) error {
						_, err := child.CreateNode(CreateNodeOptions{})
						return err
					}
				}
				results, err := parent.commitOrderedPages(context.Background(), callbacks, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				for i, result := range results {
					if result.state != orderedPageCommitted {
						t.Fatalf("result %d = %+v, want committed", i, result)
					}
				}
				if err := parent.Rollback(); err != nil {
					t.Fatal(err)
				}
			}
			if db.commitID != logicalUpdates {
				t.Fatalf("logical commit ID = %d, want %d", db.commitID, logicalUpdates)
			}
			if got := commits.Load(); got != test.want {
				t.Fatalf("physical Commit calls = %d, want %d", got, test.want)
			}
		})
	}
}
