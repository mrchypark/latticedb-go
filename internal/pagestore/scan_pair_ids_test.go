//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"testing"
)

func pairKey(prefix byte, id uint64) []byte {
	key := make([]byte, 9)
	key[0] = prefix
	binary.BigEndian.PutUint64(key[1:], id)
	return key
}

func TestScanPairIDsOrdersPrefixAndAllowsNestedRead(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pairs"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{9, 2, 7} {
		if err := write.Put("pairs", pairKey('P', id), []byte{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := write.Put("values", pairKey('P', 7), []byte("nested")); err != nil {
		t.Fatal(err)
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	var got []uint64
	if err := read.ScanPairIDs(context.Background(), "pairs", []byte("P"), []byte("Q"), func(id uint64) error {
		got = append(got, id)
		value, err := read.GetBounded("values", pairKey('P', 7), 32)
		if err != nil || string(value) != "nested" {
			return errors.New("nested read failed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []uint64{2, 7, 9}) {
		t.Fatalf("ids = %v", got)
	}
}

func TestScanPairIDsStopsOnEOFAndHonorsCancellation(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pairs"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	write, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{1, 2, 3} {
		if err := write.Put("pairs", pairKey('P', id), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	read, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	var got []uint64
	if err := read.ScanPairIDs(context.Background(), "pairs", []byte("P"), []byte("Q"), func(id uint64) error {
		got = append(got, id)
		return io.EOF
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []uint64{1}) {
		t.Fatalf("EOF ids = %v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got = nil
	if err := read.ScanPairIDs(ctx, "pairs", []byte("P"), []byte("Q"), func(id uint64) error {
		got = append(got, id)
		return nil
	}); !errors.Is(err, context.Canceled) || len(got) != 0 {
		t.Fatalf("cancel err=%v ids=%v", err, got)
	}
}
