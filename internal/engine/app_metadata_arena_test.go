package engine

import (
	"bytes"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPersistedAppMetadataChangesOwnsPackedBytes(t *testing.T) {
	changes := map[string]appMetadataChange{
		"z":        {value: []byte("last")},
		"a":        {value: []byte{}},
		"nil":      {delete: true},
		"\xff\x00": {value: bytes.Repeat([]byte{7}, 70000)},
	}
	for i := 0; i < 5; i++ {
		changes[strings.Repeat(string(rune('b'+i)), 20000)] = appMetadataChange{value: bytes.Repeat([]byte{byte(i)}, 20000)}
	}
	got := persistedAppMetadataChanges(changes)
	if len(got) != len(changes) {
		t.Fatal("lost changes")
	}
	for i, entry := range got {
		if i > 0 && bytes.Compare(got[i-1].Key, entry.Key) >= 0 {
			t.Fatal("noncanonical key order")
		}
		want := changes[string(entry.Key)]
		if !bytes.Equal(entry.Value, want.value) || (entry.Value == nil) != (want.value == nil) || entry.Delete != want.delete {
			t.Fatalf("changed entry %q", entry.Key)
		}
		if cap(entry.Key) != len(entry.Key) || cap(entry.Value) != len(entry.Value) {
			t.Fatal("packed bytes expose adjacent capacity")
		}
	}
	frozenKeys := make([][]byte, len(got))
	frozenValues := make([][]byte, len(got))
	for i, entry := range got {
		frozenKeys[i] = slices.Clone(entry.Key)
		frozenValues[i] = slices.Clone(entry.Value)
	}
	for _, entry := range changes {
		clear(entry.value)
	}
	for i, entry := range got {
		if !bytes.Equal(entry.Value, frozenValues[i]) {
			t.Fatal("source mutation changed packed value")
		}
		_ = append(entry.Key, 99)
		_ = append(entry.Value, 88)
	}
	for i, entry := range got {
		if !bytes.Equal(entry.Key, frozenKeys[i]) || !bytes.Equal(entry.Value, frozenValues[i]) {
			t.Fatal("append corrupted packed neighbor")
		}
	}
	// A key must not share a packed value's writable storage.
	clear(got[0].Key)
	for i := 1; i < len(got); i++ {
		if !bytes.Equal(got[i].Key, frozenKeys[i]) {
			t.Fatal("keys overlap")
		}
	}
}

func TestMetadataPackedBlocksPersistMixedChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "packed")
	db, err := Open(path, OpenOptions{Create: true, PageStorage: true, PageSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	want := map[string][]byte{"nil": nil, "empty": {}, "deleted": []byte("old")}
	for i := range 4 {
		want[strings.Repeat(string(rune('a'+i)), 20000)] = bytes.Repeat([]byte{byte(i + 1)}, 40000)
	}
	if err := db.Update(func(tx *Tx) error {
		for key, value := range want {
			if err := tx.PutAppMetadata([]byte(key), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		if err := tx.DeleteAppMetadata([]byte("deleted")); err != nil {
			return err
		}
		for key, value := range want {
			if key == "deleted" {
				continue
			}
			if err := tx.PutAppMetadata([]byte(key), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	delete(want, "deleted")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, OpenOptions{PageStorage: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		for key, expected := range want {
			value, found, err := tx.GetAppMetadata([]byte(key))
			if err != nil || !found || !bytes.Equal(value, expected) || (value == nil) != (expected == nil) {
				t.Fatalf("reopened metadata mismatch: key length=%d found=%v err=%v", len(key), found, err)
			}
		}
		_, found, err := tx.GetAppMetadata([]byte("deleted"))
		if found || err != nil {
			t.Fatalf("deleted key found=%v err=%v", found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
