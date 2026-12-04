//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestMappedHeadroomForExistingStore(t *testing.T) {
	db, path := openTestDB(t)
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := write.Put("payload", []byte("large"), bytes.Repeat([]byte("x"), 2<<20)); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	want := mmapSizeFor(info.Size())
	extended := runtime.GOOS != "windows" && strconv.IntSize >= 64
	if extended {
		if db.mapSize <= want {
			t.Fatalf("mapped headroom=%d, base capacity=%d, initial=%d, file=%d", db.mapSize, want, mappedHeadroom(path, false), info.Size())
		}
	} else if db.mapSize != want {
		t.Fatalf("mapped size=%d, base capacity=%d, initial=%d, file=%d", db.mapSize, want, mappedHeadroom(path, false), info.Size())
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	write, err = db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := write.Put("revision", []byte("current"), []byte("bounded")); err != nil {
		t.Fatal(err)
	}
	if extended {
		if err := write.Commit(); err != nil {
			t.Fatalf("bounded write with pinned reader: %v", err)
		}
	} else {
		if err := write.Commit(); !errors.Is(err, ErrSnapshotGrowth) {
			t.Fatalf("base mapping commit=%v, want ErrSnapshotGrowth", err)
		}
		if err := read.Rollback(); err != nil {
			t.Fatal(err)
		}
		if err := write.Commit(); err != nil {
			t.Fatalf("retry after releasing reader: %v", err)
		}
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() > db.mapSize {
		t.Fatalf("file grew to mapping reserve: file=%d map=%d", after.Size(), db.mapSize)
	}
}

func TestWritableOpenKeepsOrderedCommitSyncs(t *testing.T) {
	db, _ := openTestDB(t)
	if db.db.NoSync {
		t.Fatal("writable store disabled bbolt's data-before-meta sync ordering")
	}
}

func TestMmapHeadroomFallsBackToBasePolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fallback.db")
	base, err := bolt.Open(path, 0o600, &bolt.Options{InitialMmapSize: int(initialMmapSize)})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	calls := 0
	open := func(path string, mode os.FileMode, options *bolt.Options) (*bolt.DB, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("cannot allocate memory")
		}
		return bolt.Open(path, mode, options)
	}
	db, mapped, err := openBoltWithMmapFallback(path, Options{}, 4<<20, open)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if calls != 2 || mapped != initialMmapSize {
		t.Fatalf("open attempts=%d mapped=%d", calls, mapped)
	}
}
