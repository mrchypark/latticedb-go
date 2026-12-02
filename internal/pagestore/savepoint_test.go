//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"errors"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestUndoSavepointRollbackRestoresBeforeImagesAndBuckets(t *testing.T) {
	db, _ := openTestDB(t)
	seed, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	put(t, seed, "records", "keep", "before")
	put(t, seed, "records", "delete", "gone later")
	if _, err := seed.tx.CreateBucketIfNotExists([]byte("empty")); err != nil {
		t.Fatal(err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("keep"), []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutOwned("records", []byte("keep"), []byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete("records", []byte("delete")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("new"), []byte("discard")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete("missing", []byte("key")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("created", []byte("key"), []byte("discard")); err != nil {
		t.Fatal(err)
	}
	writeBytes, writeOps := tx.writeBytes, tx.writeOps
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}

	for key, want := range map[string]string{"keep": "before", "delete": "gone later"} {
		got, err := tx.Get("records", []byte(key))
		if err != nil || string(got) != want {
			t.Fatalf("records/%s = %q, %v; want %q", key, got, err, want)
		}
	}
	if got, err := tx.Get("records", []byte("new")); err != nil || got != nil {
		t.Fatalf("new record = %q, %v", got, err)
	}
	if tx.tx.Bucket([]byte("empty")) == nil {
		t.Fatal("rollback removed existing empty bucket")
	}
	if tx.tx.Bucket([]byte("created")) != nil || tx.tx.Bucket([]byte("missing")) != nil {
		t.Fatal("rollback retained absent bucket")
	}
	if tx.writeBytes != writeBytes || tx.writeOps != writeOps {
		t.Fatalf("rollback counters = %d bytes, %d ops; want %d bytes, %d ops", tx.writeBytes, tx.writeOps, writeBytes, writeOps)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	for key, want := range map[string]string{"keep": "before", "delete": "gone later"} {
		got, err := read.Get("records", []byte(key))
		if err != nil || string(got) != want {
			t.Fatalf("committed records/%s = %q, %v; want %q", key, got, err, want)
		}
	}
	if read.tx.Bucket([]byte("empty")) == nil || read.tx.Bucket([]byte("created")) != nil || read.tx.Bucket([]byte("missing")) != nil {
		t.Fatal("committed bucket state differs from the savepoint")
	}
	if got, err := read.Get("records", []byte("new")); err != nil || got != nil {
		t.Fatalf("committed new record = %q, %v", got, err)
	}
}

func TestUndoSavepointLimitRejectsBeforeMutation(t *testing.T) {
	db, _ := openTestDB(t)
	seed, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	put(t, seed, "records", "key", "before")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*Tx) error
	}{
		{"put", func(tx *Tx) error { return tx.Put("created", []byte("key"), []byte("value")) }},
		{"put owned", func(tx *Tx) error { return tx.PutOwned("records", []byte("key"), []byte("value")) }},
		{"delete", func(tx *Tx) error { return tx.Delete("records", []byte("key")) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx, err := db.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			sp, err := tx.BeginSavepoint(0)
			if err != nil {
				t.Fatal(err)
			}
			if err := test.mutate(tx); !errors.Is(err, ErrSavepointLimit) {
				t.Fatalf("mutation limit = %v", err)
			}
			got, err := tx.Get("records", []byte("key"))
			if err != nil || !bytes.Equal(got, []byte("before")) {
				t.Fatalf("limited mutation changed record to %q, %v", got, err)
			}
			if tx.tx.Bucket([]byte("created")) != nil || tx.writeBytes != 0 || tx.writeOps != 0 {
				t.Fatal("limited mutation changed transaction state")
			}
			if err := sp.Rollback(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUndoSavepointRollbackRemovesBucketCreatedByFailedPut(t *testing.T) {
	db, _ := openTestDB(t)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("created", nil, []byte("value")); !errors.Is(err, bolt.ErrKeyRequired) {
		t.Fatalf("empty-key Put error = %v", err)
	}
	if tx.tx.Bucket([]byte("created")) != nil || tx.writeBytes != 0 || tx.writeOps != 0 {
		t.Fatal("empty-key Put mutated the transaction")
	}
	if err := tx.SetWriteBudget(0); err != nil {
		t.Fatalf("empty-key Put blocked later budget setup: %v", err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestPutOversizedKeyDoesNotCreateBucketOrBlockBudget(t *testing.T) {
	db, _ := openTestDB(t)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	key := make([]byte, bolt.MaxKeySize+1)
	if err := tx.Put("created", key, []byte("value")); !errors.Is(err, bolt.ErrKeyTooLarge) {
		t.Fatalf("oversized-key Put error = %v", err)
	}
	if tx.tx.Bucket([]byte("created")) != nil || tx.writeBytes != 0 || tx.writeOps != 0 || tx.writeBudgetUsed != 0 {
		t.Fatal("oversized-key Put mutated the transaction")
	}
	if err := tx.SetWriteBudget(0); err != nil {
		t.Fatalf("oversized-key Put blocked later budget setup: %v", err)
	}
}

func TestUndoSavepointCommitKeepsChanges(t *testing.T) {
	db, _ := openTestDB(t)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := sp.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	got, err := read.Get("records", []byte("key"))
	if err != nil || !bytes.Equal(got, []byte("value")) {
		t.Fatalf("committed value = %q, %v", got, err)
	}
}

func TestSavepointRollbackRetainsJournalChargeUntilOuterCommit(t *testing.T) {
	db, _ := openTestDB(t)
	seed, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	put(t, seed, "records", "key", "before")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("key"), []byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if tx.savepointRetained == 0 {
		t.Fatal("rollback released its journal charge")
	}

	sp, err = tx.BeginSavepoint(tx.savepointRetained)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("key"), []byte("again")); !errors.Is(err, ErrSavepointLimit) {
		t.Fatalf("consecutive savepoint mutation = %v, want ErrSavepointLimit", err)
	}
	got, err := tx.Get("records", []byte("key"))
	if err != nil || !bytes.Equal(got, []byte("before")) {
		t.Fatalf("rejected mutation changed value to %q, %v", got, err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestWriteBudgetReservesRollbackWorkBeforeMutation(t *testing.T) {
	db, _ := openTestDB(t)
	seed, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	put(t, seed, "records", "key", "before")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name    string
		forward func(*Tx) uint64
		mutate  func(*Tx) error
	}{
		{
			name:    "put",
			forward: func(tx *Tx) uint64 { return tx.mutationWork("records", []byte("key"), []byte("after")) },
			mutate:  func(tx *Tx) error { return tx.Put("records", []byte("key"), []byte("after")) },
		},
		{
			name:    "delete",
			forward: func(tx *Tx) uint64 { return tx.mutationWork("records", []byte("key"), nil) },
			mutate:  func(tx *Tx) error { return tx.Delete("records", []byte("key")) },
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx, err := db.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := tx.SetWriteBudget(test.forward(tx)); err != nil {
				t.Fatal(err)
			}
			sp, err := tx.BeginSavepoint(1 << 20)
			if err != nil {
				t.Fatal(err)
			}
			if err := test.mutate(tx); !errors.Is(err, ErrWriteLimit) {
				t.Fatalf("mutation error = %v, want write limit", err)
			}
			got, err := tx.Get("records", []byte("key"))
			if err != nil || !bytes.Equal(got, []byte("before")) || tx.writeBudgetUsed != 0 {
				t.Fatalf("rejected mutation value=%q error=%v used=%d", got, err, tx.writeBudgetUsed)
			}
			if err := sp.Rollback(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWriteBudgetRetainsRejectedWorkAndPreventsBucketCreation(t *testing.T) {
	db, _ := openTestDB(t)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := tx.SetWriteBudget(0); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("created", []byte("key"), []byte("value")); !errors.Is(err, ErrWriteLimit) {
		t.Fatalf("new bucket error = %v", err)
	}
	if tx.tx.Bucket([]byte("created")) != nil || tx.writeBudgetUsed != 0 {
		t.Fatal("write budget failure mutated the transaction")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// A rollback must not return previously admitted physical work to the budget.
	tx, err = db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	forward := addWriteWork(tx.mutationWork("records", []byte("key"), []byte("value")), tx.bucketWork("records"))
	budget := addWriteWork(forward, tx.bucketWork("records"))
	if err := tx.SetWriteBudget(budget); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	used := tx.writeBudgetUsed
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if tx.writeBudgetUsed != used {
		t.Fatalf("rollback refunded work: %d -> %d", used, tx.writeBudgetUsed)
	}
	if err := tx.Put("records", []byte("second"), []byte("value")); !errors.Is(err, ErrWriteLimit) {
		t.Fatalf("post-rollback mutation error = %v, want write limit", err)
	}
}
