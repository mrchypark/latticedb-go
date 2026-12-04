//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func deleteAfterReadBounded(tx *Tx, bucket string, key []byte, maxBytes uint64, check func([]byte) error) error {
	if err := tx.ReadBounded(bucket, key, maxBytes, check); err != nil {
		return err
	}
	return tx.Delete(bucket, key)
}

func TestDeleteCheckedMatchesReadBoundedThenDelete(t *testing.T) {
	for _, test := range []struct {
		name     string
		key      []byte
		maxBytes uint64
		check    func([]byte) error
		wantErr  error
	}{
		{name: "present", key: []byte("present"), maxBytes: 32, check: func([]byte) error { return nil }},
		{name: "missing", key: []byte("missing"), maxBytes: 32, check: func([]byte) error { return nil }},
		{name: "callback", key: []byte("present"), maxBytes: 32, check: func([]byte) error { return ioSentinel{} }, wantErr: ioSentinel{}},
		{name: "oversize", key: []byte("large"), maxBytes: 3, check: func([]byte) error { return nil }, wantErr: ErrValueTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			baselineDB, _ := openTestDB(t)
			checkedDB, _ := openTestDB(t)
			for _, db := range []*DB{baselineDB, checkedDB} {
				seed, err := db.Begin(true)
				if err != nil {
					t.Fatal(err)
				}
				put(t, seed, "records", "present", "value")
				put(t, seed, "records", "large", "large value")
				if err := seed.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			baseline, err := baselineDB.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			checked, err := checkedDB.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			var baselineSeen, checkedSeen []byte
			baselineErr := deleteAfterReadBounded(baseline, "records", test.key, test.maxBytes, func(value []byte) error {
				baselineSeen = bytes.Clone(value)
				return test.check(value)
			})
			checkedErr := checked.DeleteChecked("records", test.key, test.maxBytes, func(value []byte) error {
				checkedSeen = bytes.Clone(value)
				return test.check(value)
			})
			if !errors.Is(baselineErr, test.wantErr) || !errors.Is(checkedErr, test.wantErr) {
				t.Fatalf("errors = %v, %v; want %v", baselineErr, checkedErr, test.wantErr)
			}
			if !bytes.Equal(baselineSeen, checkedSeen) || baseline.writeOps != checked.writeOps || baseline.writeBudgetUsed != checked.writeBudgetUsed {
				t.Fatalf("observable state differs: seen=%q/%q ops=%d/%d budget=%d/%d", baselineSeen, checkedSeen, baseline.writeOps, checked.writeOps, baseline.writeBudgetUsed, checked.writeBudgetUsed)
			}
			baselineValue, err := baseline.Get("records", test.key)
			if err != nil {
				t.Fatal(err)
			}
			checkedValue, err := checked.Get("records", test.key)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(baselineValue, checkedValue) {
				t.Fatalf("values = %q, %q", baselineValue, checkedValue)
			}
			_ = baseline.Rollback()
			_ = checked.Rollback()
		})
	}
}

type ioSentinel struct{}

func (ioSentinel) Error() string { return "checked delete callback" }

func TestDeleteCheckedSavepointAndBudget(t *testing.T) {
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
	defer tx.Rollback()
	forward := tx.mutationWork("records", []byte("key"), nil)
	if err := tx.SetWriteBudget(forward); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteChecked("records", []byte("key"), 32, func([]byte) error { return nil }); !errors.Is(err, ErrWriteLimit) {
		t.Fatalf("budget error = %v", err)
	}
	if got, err := tx.Get("records", []byte("key")); err != nil || string(got) != "before" || tx.writeBudgetUsed != 0 {
		t.Fatalf("budget rejection mutated transaction: %q %v %d", got, err, tx.writeBudgetUsed)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	tx, err = db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	sp, err = tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteChecked("records", []byte("key"), 32, func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got, err := tx.Get("records", []byte("key")); err != nil || string(got) != "before" {
		t.Fatalf("savepoint rollback = %q %v", got, err)
	}
}

func TestDeleteCheckedCursorAndBucketSemantics(t *testing.T) {
	db, _ := openTestDB(t)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	put(t, tx, "records", "first", "value")
	put(t, tx, "records", "second", "value")
	bucket := tx.tx.Bucket([]byte("records"))
	stats := tx.tx.Stats()
	before := stats.GetCursorCount()
	called := false
	if err := tx.DeleteChecked("records", []byte("missing"), 32, func([]byte) error { called = true; return nil }); err != nil {
		t.Fatal(err)
	}
	stats = tx.tx.Stats()
	if called || tx.writeOps != 3 || stats.GetCursorCount()-before != 1 {
		t.Fatalf("missing state: called=%t ops=%d cursors=%d", called, tx.writeOps, stats.GetCursorCount()-before)
	}
	if got := bucket.Get([]byte("second")); !bytes.Equal(got, []byte("value")) {
		t.Fatalf("Seek next key was deleted: %q", got)
	}
	if _, err := bucket.CreateBucket([]byte("nested")); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteChecked("records", []byte("nested"), 32, func([]byte) error { t.Fatal("bucket value called checker"); return nil }); !errors.Is(err, bolt.ErrIncompatibleValue) || !bytes.Contains([]byte(err.Error()), []byte(`pagestore: delete from bucket "records"`)) {
		t.Fatalf("nested bucket error = %v", err)
	}
}

func TestDeleteCheckedMissingSuccessorUsesDeleteBudgetAndSavepointSemantics(t *testing.T) {
	db, _ := openTestDB(t)
	seed, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	put(t, seed, "records", "after", "a value that must not be charged")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	forward := tx.mutationWork("records", []byte("before"), nil)
	if err := tx.SetWriteBudget(2 * forward); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	if err := tx.DeleteChecked("records", []byte("before"), 1, func([]byte) error { called = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if called || tx.writeBudgetUsed != 2*forward {
		t.Fatalf("missing successor charged/called incorrectly: called=%t budget=%d want=%d", called, tx.writeBudgetUsed, 2*forward)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got, err := tx.Get("records", []byte("after")); err != nil || string(got) != "a value that must not be charged" {
		t.Fatalf("savepoint changed successor: %q %v", got, err)
	}
}

func TestDeleteCheckedEmptyAndNilKeysMatchDelete(t *testing.T) {
	for _, key := range [][]byte{nil, {}} {
		t.Run(string(key), func(t *testing.T) {
			baselineDB, _ := openTestDB(t)
			checkedDB, _ := openTestDB(t)
			for _, db := range []*DB{baselineDB, checkedDB} {
				seed, err := db.Begin(true)
				if err != nil {
					t.Fatal(err)
				}
				put(t, seed, "records", "present", "value")
				if err := seed.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			baseline, err := baselineDB.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			checked, err := checkedDB.Begin(true)
			if err != nil {
				t.Fatal(err)
			}
			baselineErr := baseline.Delete("records", key)
			called := false
			checkedErr := checked.DeleteChecked("records", key, 32, func([]byte) error { called = true; return nil })
			if baselineErr != nil || checkedErr != nil || called || baseline.writeOps != checked.writeOps {
				t.Fatalf("empty key behavior differs: errors=%v/%v called=%t ops=%d/%d", baselineErr, checkedErr, called, baseline.writeOps, checked.writeOps)
			}
			_ = baseline.Rollback()
			_ = checked.Rollback()
		})
	}
}

func TestDeleteCheckedReadOnlyAndNilCallback(t *testing.T) {
	if err := (*Tx)(nil).DeleteChecked("records", []byte("key"), 1, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil transaction = %v", err)
	}
	db, _ := openTestDB(t)
	seed, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	put(t, seed, "records", "key", "value")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	if err := read.DeleteChecked("missing", []byte("key"), 32, func([]byte) error { return nil }); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only missing bucket = %v", err)
	}
	corrupt := errors.New("corrupt metadata")
	if err := read.DeleteChecked("records", []byte("key"), 32, func([]byte) error { return corrupt }); !errors.Is(err, corrupt) {
		t.Fatalf("read-only validation precedence = %v", err)
	}
	if err := read.DeleteChecked("records", []byte("key"), 32, nil); err == nil {
		t.Fatal("nil callback accepted")
	}
}

// A cached cursor must restart its search after writes, deletes, pair reads and
// savepoint rollback. It must not retain a bucket removed by rollback.
func TestDeleteCheckedReusesCursorAcrossMutationsAndRollback(t *testing.T) {
	db, _ := openTestDB(t)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 0; i < 512; i++ {
		if err := tx.Put("records", []byte(fmt.Sprintf("key/%04d", i)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	stats := tx.tx.Stats()
	before := stats.GetCursorCount()
	for i := 0; i < 512; i++ {
		key := []byte(fmt.Sprintf("key/%04d", (i*127)%512))
		if err := tx.DeleteChecked("records", key, 32, func(value []byte) error {
			if string(value) != "value" {
				t.Fatalf("stale value %q", value)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	stats = tx.tx.Stats()
	if got := stats.GetCursorCount() - before; got != 1 {
		t.Fatalf("cached deletes created %d cursors, want1", got)
	}
	if err := tx.Put("records", []byte("key/0256"), []byte("updated")); err != nil {
		t.Fatal(err)
	}
	if err := tx.ReadPairBounded("records", []byte("key/0256"), []byte("missing"), 32, func(left, right []byte) error {
		if string(left) != "updated" || right != nil {
			t.Fatalf("pair after deletes=%q,%q", left, right)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteChecked("records", []byte("key/0256"), 32, func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	seen := false
	if err := tx.DeleteChecked("records", []byte("key/0256"), 32, func(value []byte) error {
		seen = true
		if string(value) != "updated" {
			t.Fatal("rollback restored stale value")
		}
		return nil
	}); err != nil || !seen {
		t.Fatalf("delete after rollback=%v seen=%v", err, seen)
	}
	sp, err = tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("temporary", []byte("key"), []byte("temporary")); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteChecked("temporary", []byte("key"), 32, func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("temporary", []byte("key"), []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteChecked("temporary", []byte("key"), 32, func(value []byte) error {
		if string(value) != "replacement" {
			t.Fatal("cached removed bucket")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if value, err := tx.Get("temporary", []byte("key")); err != nil || value != nil {
		t.Fatalf("recreated bucket delete=%q %v", value, err)
	}
}
