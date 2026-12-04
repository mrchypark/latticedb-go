//go:build linux

package pagestore

import (
	"bytes"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
)

func TestMappedGrowthRespectsFileLimit(t *testing.T) {
	if path := os.Getenv("LATTICEDB_FSIZE_PATH"); path != "" {
		signal.Ignore(syscall.SIGXFSZ)
		const limit = uint64(8 << 20)
		if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: limit, Max: limit}); err != nil {
			t.Fatal(err)
		}
		db, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		write, err := db.Begin(true)
		if err != nil {
			t.Fatal(err)
		}
		if err := write.Put("payload", []byte("second"), bytes.Repeat([]byte("y"), 2<<20)); err != nil {
			t.Fatal(err)
		}
		if err := write.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return
	}

	path := filepath.Join(t.TempDir(), "file-limit.db")
	db, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := write.Put("payload", []byte("first"), bytes.Repeat([]byte("x"), 2<<20)); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	command := exec.Command(os.Args[0], "-test.run=^TestMappedGrowthRespectsFileLimit$")
	command.Env = append(os.Environ(), "LATTICEDB_FSIZE_PATH="+path)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("limited growth: %v\n%s", err, output)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() > 8<<20 {
		t.Fatalf("file grew past limit: %d", info.Size())
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	for _, key := range []string{"first", "second"} {
		got, err := read.Get("payload", []byte(key))
		if err != nil || len(got) != 2<<20 {
			t.Fatalf("payload %q len=%d err=%v", key, len(got), err)
		}
	}
}
