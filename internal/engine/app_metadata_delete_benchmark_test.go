package engine

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"
)

// BenchmarkAppMetadataPruneDeleteDisk reproduces the metadata-only part of
// Rhiza issue #278. It does not use Rhiza receipt JSON: each entry has a
// deterministic, owned byte payload so the benchmark measures this API's
// metadata mutation, persistence, and rollback paths only.
//
// A fixture spans slots [257, 513). gap selects populated slots and batch
// selects request entries per populated slot. Slot 513 is a retained boundary
// that every commit and rollback must preserve.
func BenchmarkAppMetadataPruneDeleteDisk(b *testing.B) {
	for _, gap := range []int{1, 8} {
		for _, batch := range []int{1, 8} {
			name := fmt.Sprintf("slots_256/gap_%d/batch_%d", gap, batch)
			b.Run(name, func(b *testing.B) {
				fixture := newAppMetadataDeleteFixture(gap, batch)
				db, err := Open(filepath.Join(b.TempDir(), "metadata.ltdb"), OpenOptions{Create: true, PageStorage: true, PageSize: 4096})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = db.Close() })

				b.Run("mutation_staging_with_rollback", func(b *testing.B) {
					benchmarkAppMetadataDeletePhase(b, db, fixture, false)
				})
				b.Run("mutation_staging_and_commit", func(b *testing.B) {
					benchmarkAppMetadataDeletePhase(b, db, fixture, true)
				})
			})
		}
	}
}

type appMetadataDeleteEntry struct {
	key   []byte
	value []byte
}

type appMetadataDeleteFixture struct {
	entries  []appMetadataDeleteEntry
	boundary appMetadataDeleteEntry
}

func newAppMetadataDeleteFixture(gap, batch int) appMetadataDeleteFixture {
	const firstSlot = 257
	const slotCount = 256
	const boundarySlot = firstSlot + slotCount

	fixture := appMetadataDeleteFixture{
		boundary: appMetadataDeleteEntry{
			key:   []byte(fmt.Sprintf("prune/slot/%06d", boundarySlot)),
			value: appMetadataDeletePayload(boundarySlot, -1),
		},
	}
	for slot := firstSlot; slot < boundarySlot; slot += gap {
		fixture.entries = append(fixture.entries, appMetadataDeleteEntry{
			key:   []byte(fmt.Sprintf("prune/slot/%06d", slot)),
			value: appMetadataDeletePayload(slot, -1),
		})
		for request := range batch {
			fixture.entries = append(fixture.entries, appMetadataDeleteEntry{
				key:   []byte(fmt.Sprintf("prune/request/%06d/%02d", slot, request)),
				value: appMetadataDeletePayload(slot, request),
			})
		}
	}
	return fixture
}

func appMetadataDeletePayload(slot, request int) []byte {
	payload := make([]byte, 64)
	copy(payload, "latticedb metadata prune fixture v1")
	binary.BigEndian.PutUint32(payload[48:], uint32(slot))
	binary.BigEndian.PutUint32(payload[52:], uint32(request+1))
	for index := 56; index < len(payload); index++ {
		payload[index] = byte(slot + request + index)
	}
	return payload
}

func benchmarkAppMetadataDeletePhase(b *testing.B, db *DB, fixture appMetadataDeleteFixture, commit bool) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		seedAppMetadataDeleteFixture(b, db, fixture)
		b.StartTimer()

		if commit {
			if err := db.Update(func(tx *Tx) error {
				return deleteAppMetadataFixture(tx, fixture)
			}); err != nil {
				b.Fatal(err)
			}
		} else {
			tx, err := db.Begin(false)
			if err != nil {
				b.Fatal(err)
			}
			if err := deleteAppMetadataFixture(tx, fixture); err != nil {
				_ = tx.Rollback()
				b.Fatal(err)
			}
			if err := tx.Rollback(); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		verifyAppMetadataDeleteFixture(b, db, fixture, commit)
	}
}

func seedAppMetadataDeleteFixture(tb testing.TB, db *DB, fixture appMetadataDeleteFixture) {
	tb.Helper()
	if err := db.Update(func(tx *Tx) error {
		for _, entry := range fixture.entries {
			if err := tx.PutAppMetadata(entry.key, entry.value); err != nil {
				return err
			}
		}
		return tx.PutAppMetadata(fixture.boundary.key, fixture.boundary.value)
	}); err != nil {
		tb.Fatal(err)
	}
}

func deleteAppMetadataFixture(tx *Tx, fixture appMetadataDeleteFixture) error {
	for _, entry := range fixture.entries {
		if err := tx.DeleteAppMetadata(entry.key); err != nil {
			return err
		}
	}
	return nil
}

func verifyAppMetadataDeleteFixture(tb testing.TB, db *DB, fixture appMetadataDeleteFixture, deleted bool) {
	tb.Helper()
	if err := db.View(func(tx *Tx) error {
		for _, entry := range fixture.entries {
			value, found, err := tx.GetAppMetadata(entry.key)
			if err != nil {
				return err
			}
			if found == deleted || found && !bytes.Equal(value, entry.value) {
				return fmt.Errorf("metadata %q found=%t value=%x deleted=%t", entry.key, found, value, deleted)
			}
		}
		value, found, err := tx.GetAppMetadata(fixture.boundary.key)
		if err != nil {
			return err
		}
		if !found || !bytes.Equal(value, fixture.boundary.value) {
			return fmt.Errorf("boundary metadata %q found=%t value=%x", fixture.boundary.key, found, value)
		}
		return nil
	}); err != nil {
		tb.Fatal(err)
	}
}
