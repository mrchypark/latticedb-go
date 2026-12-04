package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func (page *PageGraph) PutMetadata(key, value []byte, remove bool) error {
	if len(key) == 0 || len(key) > maxAppMetadataKeyBytes {
		return errors.New("invalid application metadata key length")
	}
	if remove {
		return page.deleteMetadata(key)
	}
	digest := sha256.Sum256(key)
	err := page.Tx.ReadBounded(pageMetadataBucket, digest[:], page.recordLimit(), func(data []byte) error {
		return page.validateStoredMetadata(digest[:], data, key)
	})
	if errors.Is(err, pagestore.ErrValueTooLarge) {
		return fmt.Errorf("%w: metadata record too large", ErrLoadResourceLimit)
	}
	if err != nil {
		return err
	}
	data, err := encodePageRecord(6, func(e *binaryEncoder) { e.bytes(key); e.bytes(value) })
	if err != nil {
		return err
	}
	if uint64(len(data)) > page.recordLimit() {
		return fmt.Errorf("%w: metadata record too large", ErrLoadResourceLimit)
	}
	// encodePageRecord returns a fresh buffer; transfer it directly to bbolt.
	return page.Tx.PutOwned(pageMetadataBucket, digest[:], data)
}

// Keep the delete key out of PutOwned's retained-key path so the digest can
// stay on the stack. DeleteChecked only uses it during its synchronous call.
func (page *PageGraph) deleteMetadata(key []byte) error {
	digest := sha256.Sum256(key)
	err := page.Tx.DeleteChecked(pageMetadataBucket, digest[:], page.recordLimit(), func(data []byte) error {
		return page.validateStoredMetadata(digest[:], data, key)
	})
	if errors.Is(err, pagestore.ErrValueTooLarge) {
		return fmt.Errorf("%w: metadata record too large", ErrLoadResourceLimit)
	}
	return err
}

// validateStoredMetadata checks a borrowed bbolt value under the transaction
// lock. It never retains or copies the stored key/value bytes.
func (page *PageGraph) validateStoredMetadata(hash, data, expectedKey []byte) error {
	maxBytes := page.recordLimit()
	payload, err := decodePageRecordPayload(data, 6, maxBytes)
	if err != nil {
		return err
	}
	allocationLeft := multiplySaturated(maxBytes, 2)
	storedKey, remaining, allocationLeft, err := readBorrowedMetadataBytes(payload, allocationLeft)
	if err != nil {
		return fmt.Errorf("decode metadata page: %w", err)
	}
	_, remaining, _, err = readBorrowedMetadataBytes(remaining, allocationLeft)
	if err != nil {
		return fmt.Errorf("decode metadata page: %w", err)
	}
	if len(remaining) != 0 {
		return errors.New("decode metadata page: binary payload has trailing data")
	}
	digest := sha256.Sum256(storedKey)
	if !bytes.Equal(digest[:], hash) {
		return errors.New("metadata page key mismatch")
	}
	if !bytes.Equal(storedKey, expectedKey) {
		return errors.New("metadata key hash collision")
	}
	return nil
}

// readBorrowedMetadataBytes implements binaryDecoder.bytes for a byte-backed
// metadata record without constructing a decoder or copying the field.
func readBorrowedMetadataBytes(data []byte, allocationLeft uint64) (value, remaining []byte, nextAllocationLeft uint64, err error) {
	encoded, width := binary.Uvarint(data)
	if width <= 0 {
		_, err = binary.ReadUvarint(bytes.NewReader(data))
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, nil, allocationLeft, err
	}
	remaining = data[width:]
	if encoded == 0 {
		return nil, remaining, allocationLeft, nil
	}
	count := encoded - 1
	if count > uint64(len(remaining)) || count > uint64(^uint(0)>>1) {
		return nil, nil, allocationLeft, fmt.Errorf("%w: invalid binary collection length", ErrLoadResourceLimit)
	}
	if count > allocationLeft {
		return nil, nil, allocationLeft, fmt.Errorf("%w: binary decoded allocation exceeds limit", ErrLoadResourceLimit)
	}
	return remaining[:int(count)], remaining[int(count):], allocationLeft - count, nil
}
func (page *PageGraph) decodeMetadata(hash, data []byte) ([]byte, []byte, error) {
	d, err := decodePageRecord(data, 6, page.recordLimit())
	if err != nil {
		return nil, nil, err
	}
	key, value := d.bytes(), d.bytes()
	if err := d.finish(); err != nil {
		return nil, nil, fmt.Errorf("decode metadata page: %w", err)
	}
	digest := sha256.Sum256(key)
	if !bytes.Equal(digest[:], hash) {
		return nil, nil, errors.New("metadata page key mismatch")
	}
	return key, value, nil
}
