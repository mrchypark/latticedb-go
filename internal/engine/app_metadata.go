package engine

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/mrchypark/latticedb-go/internal/store"
)

type appMetadataChange struct {
	value  []byte
	delete bool
}

func (tx *Tx) GetAppMetadata(key []byte) ([]byte, bool, error) {
	if tx == nil || tx.closed {
		return nil, false, ErrInactiveTx
	}
	if err := validateAppMetadataKey(key); err != nil {
		return nil, false, err
	}
	value, ok := tx.graph.AppMetadata.Get(string(key))
	return slices.Clone(value), ok, nil
}

func (tx *Tx) PutAppMetadata(key, value []byte) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	if err := validateAppMetadataKey(key); err != nil {
		return err
	}
	if isGraphConstraintKey(key) {
		return fmt.Errorf("%w: reserved graph constraint metadata key", ErrInvalidArgument)
	}
	tx.putAppMetadata(string(key), value)
	return nil
}

func (tx *Tx) putAppMetadata(key string, value []byte) {
	tx.ensureAppMetadataWritable()
	cloned := slices.Clone(value)
	tx.graph.AppMetadata.Set(key, cloned)
	tx.changes.appMetadata[key] = appMetadataChange{value: cloned}
}

func (tx *Tx) DeleteAppMetadata(key []byte) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	if err := validateAppMetadataKey(key); err != nil {
		return err
	}
	if isGraphConstraintKey(key) {
		return fmt.Errorf("%w: reserved graph constraint metadata key", ErrInvalidArgument)
	}
	tx.deleteAppMetadata(string(key))
	return nil
}

func (tx *Tx) deleteAppMetadata(key string) {
	tx.ensureAppMetadataWritable()
	tx.graph.AppMetadata.Delete(key)
	tx.changes.appMetadata[key] = appMetadataChange{delete: true}
}

func (tx *Tx) ensureAppMetadataWritable() {
	if tx.changes.appMetadata != nil {
		return
	}
	tx.graph.AppMetadata = tx.graph.AppMetadata.Fork()
	tx.changes.appMetadata = make(map[string]appMetadataChange)
}

func validateAppMetadataKey(key []byte) error {
	if len(key) == 0 || len(key) > math.MaxUint16 {
		return fmt.Errorf("%w: application metadata key length must be 1..%d", ErrInvalidArgument, math.MaxUint16)
	}
	return nil
}

func persistedAppMetadataChanges(changes map[string]appMetadataChange) []store.AppMetadataChange {
	// Pack owned bytes into bounded blocks instead of one allocation per key.
	const blockLimit = 64 << 10
	capacity := 0
	for key, change := range changes {
		capacity += min(len(key), blockLimit-capacity)
		capacity += min(len(change.value), blockLimit-capacity)
		if capacity == blockLimit {
			break
		}
	}
	var block []byte
	take := func(size int) []byte {
		if size == 0 {
			return []byte{}
		}
		if cap(block)-len(block) < size {
			block = make([]byte, 0, max(capacity, size))
		}
		start := len(block)
		block = block[:start+size]
		return block[start:len(block):len(block)]
	}
	result := make([]store.AppMetadataChange, 0, len(changes))
	for key, change := range changes {
		ownedKey := take(len(key))
		copy(ownedKey, key)
		var ownedValue []byte
		if change.value != nil {
			ownedValue = take(len(change.value))
			copy(ownedValue, change.value)
		}
		result = append(result, store.AppMetadataChange{Key: ownedKey, Value: ownedValue, Delete: change.delete})
	}
	slices.SortFunc(result, func(a, b store.AppMetadataChange) int { return bytes.Compare(a.Key, b.Key) })
	return result
}
