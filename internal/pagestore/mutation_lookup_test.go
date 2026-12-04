//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"fmt"
	"testing"
)

// Count real bbolt cursors instead of compiler-dependent heap allocations.
// A plain mutation must not perform an unused lookup of the previous value.
func TestMutationsWithoutSavepointAvoidRedundantLookup(t *testing.T) {
	for _, budgeted := range []bool{false, true} {
		for _, remove := range []bool{false, true} {
			t.Run(fmt.Sprintf("budget_%t/delete_%t", budgeted, remove), func(t *testing.T) {
				db, _ := openTestDB(t)
				seed, err := db.Begin(true)
				if err != nil {
					t.Fatal(err)
				}
				for i := range 512 {
					put(t, seed, "records", fmt.Sprintf("%06d", i), "before")
				}
				if err := seed.Commit(); err != nil {
					t.Fatal(err)
				}
				tx, err := db.Begin(true)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if budgeted {
					if err := tx.SetWriteBudget(1 << 20); err != nil {
						t.Fatal(err)
					}
				}
				bucket := tx.tx.Bucket([]byte("records")) // Warm the bucket lookup for both paths.
				count := func() int64 { s := tx.tx.Stats(); return s.GetCursorCount() }
				before := count()
				if remove {
					err = tx.Delete("records", []byte("000001"))
				} else {
					err = tx.Put("records", []byte("000001"), []byte("after"))
				}
				if err != nil {
					t.Fatal(err)
				}
				wrapped := count() - before
				before = count()
				if remove {
					err = bucket.Delete([]byte("000002"))
				} else {
					err = bucket.Put([]byte("000002"), []byte("after"))
				}
				if err != nil {
					t.Fatal(err)
				}
				direct := count() - before
				if wrapped != direct {
					t.Fatalf("wrapper created %d cursors, native mutation %d; redundant before-value lookup", wrapped, direct)
				}
				if budgeted && tx.writeBudgetUsed == 0 {
					t.Fatal("mutation bypassed write budget")
				}
			})
		}
	}
}
