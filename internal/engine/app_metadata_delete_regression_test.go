package engine

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestMetadataDeletePreservesPinnedSnapshotOwnershipAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Keep this successful pinned write within the existing mmap-growth limit.
	fixture := newAppMetadataDeleteFixture(256, 1)
	seedAppMetadataDeleteFixture(t, db, fixture)
	read, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	rejected := errors.New("reject metadata deletes")
	if err := db.Update(func(tx *Tx) error {
		if err := deleteAppMetadataFixture(tx, fixture); err != nil {
			return err
		}
		return rejected
	}); !errors.Is(err, rejected) {
		t.Fatalf("rollback=%v", err)
	}
	verifyAppMetadataDeleteFixture(t, db, fixture, false)
	if err := db.Update(func(tx *Tx) error {
		key := bytes.Clone(fixture.entries[0].key)
		if err := tx.DeleteAppMetadata(key); err != nil {
			return err
		}
		for i := range key {
			key[i] = 'X'
		}
		for _, entry := range fixture.entries[1:] {
			if err := tx.DeleteAppMetadata(entry.key); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	verifyAppMetadataDeleteFixture(t, db, fixture, true)
	for _, entry := range fixture.entries {
		value, found, err := read.GetAppMetadata(entry.key)
		if err != nil || !found || !bytes.Equal(value, entry.value) {
			t.Fatalf("pinned %q found=%v err=%v", entry.key, found, err)
		}
		value[0] ^= 1
		again, _, err := read.GetAppMetadata(entry.key)
		if err != nil || !bytes.Equal(again, entry.value) {
			t.Fatal("read bytes escaped ownership", err)
		}
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	verifyAppMetadataDeleteFixture(t, db, fixture, true)
}

func TestMetadataDeleteCorruptRecordRollsBackEarlierDeletes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, key := range []string{"a-valid", "z-corrupt", "boundary"} {
		if err := db.Update(func(tx *Tx) error { return tx.PutAppMetadata([]byte(key), []byte("preserved")) }); err != nil {
			t.Fatal(err)
		}
	}
	hash := sha256.Sum256([]byte("z-corrupt"))
	write, err := db.pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	original, err := write.Get("metadata", hash[:])
	if err != nil || len(original) == 0 {
		t.Fatal("missing record", err)
	}
	corrupt := bytes.Clone(original)
	corrupt[len(corrupt)-1] ^= 1
	if err := write.Put("metadata", hash[:], corrupt); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	commitID := db.commitID
	err = db.Update(func(tx *Tx) error {
		if err := tx.DeleteAppMetadata([]byte("a-valid")); err != nil {
			return err
		}
		return tx.DeleteAppMetadata([]byte("z-corrupt"))
	})
	if err == nil {
		t.Fatal("corrupt metadata deletion succeeded")
	}
	if db.commitID != commitID {
		t.Fatal("failed deletion published a commit")
	}
	// Repair only the deliberately corrupted fixture. The preceding valid
	// deletion must have rolled back in the same physical transaction.
	write, err = db.pages.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := write.Put("metadata", hash[:], original); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		for _, key := range []string{"a-valid", "z-corrupt", "boundary"} {
			value, found, err := tx.GetAppMetadata([]byte(key))
			if err != nil || !found || string(value) != "preserved" {
				t.Fatalf("key %q lost after rollback: %q found=%v err=%v", key, value, found, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataDeleteCommitFailureRetainsRecoveryFence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error { return tx.PutAppMetadata([]byte("receipt"), []byte("preserved")) }); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("injected page commit failure")
	db.pageCommit = func(*pagestore.Tx) error { return failure }
	if err := db.Update(func(tx *Tx) error { return tx.DeleteAppMetadata([]byte("receipt")) }); !errors.Is(err, failure) || !errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("commit failure=%v", err)
	}
	if _, err := db.Begin(true); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("recovery fence=%v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		value, found, err := tx.GetAppMetadata([]byte("receipt"))
		if err != nil || !found || string(value) != "preserved" {
			t.Fatalf("failed commit deleted receipt: %q found=%v err=%v", value, found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
