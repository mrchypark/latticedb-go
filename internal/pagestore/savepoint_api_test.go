//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore_test

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestSavepointPublicAPI(t *testing.T) {
	db, err := pagestore.Open(filepath.Join(t.TempDir(), "pages.db"), pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := tx.BeginSavepoint(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("key"), []byte("discard")); err != nil {
		t.Fatal(err)
	}
	if err := sp.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put("records", []byte("key"), []byte("kept")); err != nil {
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
	if err != nil || !bytes.Equal(got, []byte("kept")) {
		t.Fatalf("committed value = %q, %v", got, err)
	}
}
