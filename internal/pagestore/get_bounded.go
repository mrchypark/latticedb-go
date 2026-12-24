//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// Has checks key presence without copying or caching the value.
func (tx *Tx) Has(bucket string, key []byte) (bool, error) {
	if tx == nil {
		return false, ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return false, err
	}
	_, found := tx.getLocked(bucket, key)
	return found, nil
}

// GetBounded returns an owned value only when its stored size is within maxBytes.
// It checks the bbolt slice length before cloning or admitting it to the cache.
func (tx *Tx) GetBounded(bucket string, key []byte, maxBytes uint64) ([]byte, error) {
	return tx.GetBoundedWithCharge(bucket, key, maxBytes, nil)
}

// ReadBounded calls read with a borrowed value only when its stored size is
// within maxBytes. It holds the transaction lock while read runs, so read must
// not retain the value or call methods on tx.
func (tx *Tx) ReadBounded(bucket string, key []byte, maxBytes uint64, read func([]byte) error) error {
	if tx == nil {
		return ErrClosed
	}
	if read == nil {
		return errors.New("pagestore: nil bounded read callback")
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}
	value, found := tx.getLocked(bucket, key)
	if !found {
		return nil
	}
	if uint64(len(value)) > maxBytes {
		return fmt.Errorf("%w: bucket %q has %d bytes, limit is %d", ErrValueTooLarge, bucket, len(value), maxBytes)
	}
	return read(value)
}

// ReadBoundedU64 is ReadBounded with a big-endian uint64 key. It keeps the
// fixed key on the caller's stack instead of allocating a slice at every read.
func (tx *Tx) ReadBoundedU64(bucket string, id, maxBytes uint64, read func([]byte) error) error {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], id)
	return tx.ReadBounded(bucket, key[:], maxBytes, read)
}

// GetBoundedWithCharge admits the value size before caching or cloning it.
// The callback runs only after the stored value is known to fit maxBytes.
func (tx *Tx) GetBoundedWithCharge(bucket string, key []byte, maxBytes uint64, charge func(uint64) error) ([]byte, error) {
	if tx == nil {
		return nil, ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, err
	}
	var ck recordCacheKey
	useCache := !tx.writable && tx.db.cache.limit != 0
	if useCache {
		ck = recordCacheKey{generation: tx.tx.ID(), bucket: bucket, key: string(key)}
		cached, hit, err := tx.db.cache.getBounded(ck, maxBytes, charge)
		if err != nil {
			return nil, err
		}
		if hit {
			return cached, nil
		}
	}
	value, found := tx.getLocked(bucket, key)
	if !found {
		return nil, nil
	}
	if uint64(len(value)) > maxBytes {
		return nil, fmt.Errorf("%w: bucket %q has %d bytes, limit is %d", ErrValueTooLarge, bucket, len(value), maxBytes)
	}
	if charge != nil {
		if err := charge(uint64(len(value))); err != nil {
			return nil, err
		}
	}
	if useCache {
		tx.db.cache.put(ck, value)
	}
	return bytes.Clone(value), nil
}

// getLocked reuses one cursor per read-only bucket. The caller holds tx.mu,
// and the returned bytes stay valid only while the transaction remains open.
func (tx *Tx) getLocked(bucket string, key []byte) ([]byte, bool) {
	if tx.writable || len(key) == 0 {
		b := tx.tx.Bucket([]byte(bucket))
		if b == nil {
			return nil, false
		}
		value := b.Get(key)
		return value, value != nil
	}
	if tx.readCursors == nil {
		tx.readCursors = make(map[string]*bolt.Cursor)
	}
	cursor := tx.readCursors[bucket]
	if cursor == nil {
		b := tx.tx.Bucket([]byte(bucket))
		if b == nil {
			return nil, false
		}
		cursor = b.Cursor()
		tx.readCursors[bucket] = cursor
	}
	storedKey, value := cursor.Seek(key)
	if !bytes.Equal(storedKey, key) {
		return nil, false
	}
	return value, true
}

// ReadPairBounded reads two borrowed records under one lock. Their combined
// size is checked before read runs; read must not retain bytes or reenter tx.
func (tx *Tx) ReadPairBounded(bucket string, first, second []byte, maxBytes uint64, read func([]byte, []byte) error) error {
	if tx == nil {
		return ErrClosed
	}
	if read == nil {
		return errors.New("pagestore: nil bounded pair callback")
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}
	if tx.pairCursor == nil || tx.pairBucket != bucket {
		b := tx.tx.Bucket([]byte(bucket))
		if b == nil {
			return nil
		}
		tx.pairCursor, tx.pairBucket = b.Cursor(), bucket
	}
	// Seek restarts at the root after mutations; retain only one search stack.
	cursor := tx.pairCursor
	key, left := cursor.Seek(first)
	if !bytes.Equal(key, first) {
		left = nil
	}
	key, right := cursor.Seek(second)
	if !bytes.Equal(key, second) {
		right = nil
	}
	if left == nil && right == nil {
		return nil
	}
	if uint64(len(left)) > maxBytes || uint64(len(right)) > maxBytes-uint64(len(left)) {
		return fmt.Errorf("%w: bucket %q pair exceeds %d bytes", ErrValueTooLarge, bucket, maxBytes)
	}
	return read(left, right)
}
