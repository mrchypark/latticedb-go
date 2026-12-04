package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func newMetadataValidationPage(t *testing.T) (*pagestore.DB, *pagestore.Tx, *PageGraph) {
	t.Helper()
	db, err := pagestore.Open(filepath.Join(t.TempDir(), "metadata"), pagestore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(true)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	return db, tx, &PageGraph{Tx: tx}
}

func metadataRecord(t *testing.T, encode func(*binaryEncoder)) []byte {
	t.Helper()
	data, err := encodePageRecord(6, encode)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func putRawMetadata(t *testing.T, page *PageGraph, key, data []byte) {
	t.Helper()
	digest := sha256.Sum256(key)
	if err := page.Tx.Put(pageMetadataBucket, digest[:], data); err != nil {
		t.Fatal(err)
	}
}

func TestPutMetadataRejectsBorrowedMalformedRecords(t *testing.T) {
	key := []byte{0, 0xff, 'k'} // Metadata keys are arbitrary bytes.
	otherKey := []byte("other")
	valid := metadataRecord(t, func(e *binaryEncoder) { e.bytes(key); e.bytes([]byte("value")) })
	corruptCRC := bytes.Clone(valid)
	corruptCRC[6] ^= 1
	badLength := metadataRecord(t, func(e *binaryEncoder) { e.u(4); e.tag('x') })
	trailing := metadataRecord(t, func(e *binaryEncoder) { e.bytes(key); e.bytes([]byte("value")); e.tag(0) })
	wrongHash := metadataRecord(t, func(e *binaryEncoder) { e.bytes(otherKey); e.bytes([]byte("value")) })
	badHeader := bytes.Clone(valid)
	badHeader[1] = 7
	binary.BigEndian.PutUint32(badHeader[2:6], crc32.ChecksumIEEE(badHeader[6:]))

	for name, data := range map[string][]byte{
		"corrupt CRC":       corruptCRC,
		"valid CRC length":  badLength,
		"valid CRC trailer": trailing,
		"valid CRC hash":    wrongHash,
		"valid CRC header":  badHeader,
	} {
		t.Run(name, func(t *testing.T) {
			db, tx, page := newMetadataValidationPage(t)
			defer db.Close()
			defer tx.Rollback()
			putRawMetadata(t, page, key, data)
			if err := page.PutMetadata(key, []byte("replacement"), false); err == nil {
				t.Fatal("PutMetadata accepted malformed stored record")
			}
			digest := sha256.Sum256(key)
			stored, err := tx.Get(pageMetadataBucket, digest[:])
			if err != nil || !bytes.Equal(stored, data) {
				t.Fatalf("stored record changed: %x %v", stored, err)
			}
		})
	}
}

func TestBorrowedMetadataValidationMatchesOwnedDecode(t *testing.T) {
	db, tx, page := newMetadataValidationPage(t)
	defer db.Close()
	defer tx.Rollback()
	key := []byte{0, 0xff, 'k'}
	valid := metadataRecord(t, func(e *binaryEncoder) { e.bytes(key); e.bytes([]byte("value")) })
	corruptCRC := bytes.Clone(valid)
	corruptCRC[6] ^= 1
	continuation := func(count int) []byte {
		return metadataRecord(t, func(e *binaryEncoder) { e.write(bytes.Repeat([]byte{0x80}, count)) })
	}
	for _, test := range []struct {
		name  string
		data  []byte
		key   []byte
		limit uint64
	}{
		{"valid", valid, key, 0},
		{"nil fields", metadataRecord(t, func(e *binaryEncoder) { e.bytes(nil); e.bytes(nil) }), nil, 0},
		{"empty fields", metadataRecord(t, func(e *binaryEncoder) { e.bytes([]byte{}); e.bytes([]byte{}) }), []byte{}, 0},
		{"CRC", corruptCRC, key, 0},
		{"header", func() []byte {
			data := bytes.Clone(valid)
			data[1] = 7
			binary.BigEndian.PutUint32(data[2:6], crc32.ChecksumIEEE(data[6:]))
			return data
		}(), key, 0},
		{"empty body", metadataRecord(t, func(*binaryEncoder) {}), key, 0},
		{"short varint", metadataRecord(t, func(e *binaryEncoder) { e.tag(0x80) }), key, 0},
		{"overflow varint 10 continuations", continuation(10), key, 0},
		{"overflow varint 11 continuations", continuation(11), key, 0},
		{"length", metadataRecord(t, func(e *binaryEncoder) { e.u(4); e.tag('x') }), key, 0},
		{"trailer", metadataRecord(t, func(e *binaryEncoder) { e.bytes(key); e.bytes(nil); e.tag(0) }), key, 0},
		{"hash", metadataRecord(t, func(e *binaryEncoder) { e.bytes([]byte("other")); e.bytes(nil) }), key, 0},
		{"record limit", valid, key, uint64(len(valid) - 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			page.MaxRecordBytes = test.limit
			digest := sha256.Sum256(test.key)
			_, _, ownedErr := page.decodeMetadata(digest[:], test.data)
			borrowedErr := page.validateStoredMetadata(digest[:], test.data, test.key)
			if (ownedErr != nil) != (borrowedErr != nil) {
				t.Fatalf("owned error=%v, borrowed error=%v", ownedErr, borrowedErr)
			}
			if ownedErr != nil && ownedErr.Error() != borrowedErr.Error() {
				t.Fatalf("error differs: owned=%q borrowed=%q", ownedErr, borrowedErr)
			}
			if errors.Is(ownedErr, ErrLoadResourceLimit) != errors.Is(borrowedErr, ErrLoadResourceLimit) {
				t.Fatalf("resource class differs: owned=%v borrowed=%v", ownedErr, borrowedErr)
			}
		})
	}
}

func TestValidateStoredMetadataAllocs(t *testing.T) {
	page := &PageGraph{}
	key := []byte{0, 0xff, 'k'}
	data := metadataRecord(t, func(e *binaryEncoder) { e.bytes(key); e.bytes([]byte("value")) })
	digest := sha256.Sum256(key)
	allocs := testing.AllocsPerRun(1_000, func() {
		if err := page.validateStoredMetadata(digest[:], data, key); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("validateStoredMetadata allocations = %v, want 0", allocs)
	}
}

func TestPutMetadataBorrowedValidationPreservesOwnershipAndReentry(t *testing.T) {
	db, tx, page := newMetadataValidationPage(t)
	defer db.Close()
	defer tx.Rollback()
	key := []byte{0, 'k', 0xff}
	value := []byte{0, 'v', 0xff}
	if err := page.PutMetadata(key, value, false); err != nil {
		t.Fatal(err)
	}
	key[1], value[1] = 'x', 'x'
	originalKey := []byte{0, 'k', 0xff}
	originalValue := []byte{0, 'v', 0xff}
	digest := sha256.Sum256(originalKey)
	data, err := tx.Get(pageMetadataBucket, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	storedKey, storedValue, err := page.decodeMetadata(digest[:], data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(storedKey, originalKey) || !bytes.Equal(storedValue, originalValue) {
		t.Fatalf("caller buffers escaped: %x %x", storedKey, storedValue)
	}

	// Updating an existing key proves Put runs after ReadBounded releases tx.mu.
	replacement := []byte("replacement")
	if err := page.PutMetadata(originalKey, replacement, false); err != nil {
		t.Fatal(err)
	}
	data, err = tx.Get(pageMetadataBucket, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	storedKey, storedValue, err = page.decodeMetadata(digest[:], data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(storedKey, originalKey) || !bytes.Equal(storedValue, replacement) {
		t.Fatalf("stored metadata = %x %x", storedKey, storedValue)
	}
	if err := page.PutMetadata(originalKey, nil, true); err != nil {
		t.Fatal(err)
	}
	if data, err := tx.Get(pageMetadataBucket, digest[:]); err != nil || data != nil {
		t.Fatalf("deleted metadata = %x %v", data, err)
	}
}

func TestPutMetadataMapsBoundedStoredRecordToResourceLimit(t *testing.T) {
	db, tx, page := newMetadataValidationPage(t)
	defer db.Close()
	defer tx.Rollback()
	key := []byte("key")
	data := metadataRecord(t, func(e *binaryEncoder) { e.bytes(key); e.bytes(bytes.Repeat([]byte{'v'}, 64)) })
	putRawMetadata(t, page, key, data)
	page.MaxRecordBytes = uint64(len(data) - 1)
	if err := page.PutMetadata(key, []byte("replacement"), false); !errors.Is(err, ErrLoadResourceLimit) {
		t.Fatalf("PutMetadata error = %v, want ErrLoadResourceLimit", err)
	}
}
