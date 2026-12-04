//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	bolt "go.etcd.io/bbolt"
)

// ScanPairIDs visits the trailing uint64 of every key under prefix in bytewise
// order. A read-only snapshot keeps one cursor across nested reads. A writable
// transaction uses Scan so callback mutations retain its existing reseek rules.
func (tx *Tx) ScanPairIDs(ctx context.Context, bucket string, prefix, end []byte, visit func(uint64) error) error {
	return tx.scanPairIDs(ctx, bucket, prefix, end, false, func(id uint64, _ []byte) error {
		return visit(id)
	})
}

// ScanPairIDsValue is ScanPairIDs with the posting value borrowed for the
// duration of each callback. The callback must not retain value.
func (tx *Tx) ScanPairIDsValue(ctx context.Context, bucket string, prefix, end []byte, visit func(uint64, []byte) error) error {
	return tx.scanPairIDs(ctx, bucket, prefix, end, true, visit)
}

func (tx *Tx) scanPairIDs(ctx context.Context, bucket string, prefix, end []byte, withValue bool, visit func(uint64, []byte) error) error {
	if ctx == nil || visit == nil {
		return errors.New("pagestore: nil scan context or callback")
	}
	if tx == nil || tx.closed || tx.tx == nil {
		return ErrClosed
	}
	if tx.writable {
		return tx.Scan(ctx, bucket, prefix, end, func(key, value []byte) error {
			if len(key) != len(prefix)+8 {
				return fmt.Errorf("invalid %s posting key", bucket)
			}
			if !withValue {
				value = nil
			}
			return visit(binary.BigEndian.Uint64(key[len(prefix):]), value)
		})
	}

	first := true
	seek := true
	var cursor *bolt.Cursor
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx.mu.Lock()
		if err := tx.check(); err != nil {
			tx.mu.Unlock()
			return err
		}
		if first {
			if b := tx.tx.Bucket([]byte(bucket)); b != nil {
				cursor = b.Cursor()
			}
			first = false
		}
		var key, value []byte
		if cursor != nil {
			if seek {
				key, value = cursor.Seek(prefix)
				seek = false
			} else {
				key, value = cursor.Next()
			}
		}
		if key == nil || end != nil && bytes.Compare(key, end) >= 0 {
			tx.mu.Unlock()
			return nil
		}
		if len(key) != len(prefix)+8 {
			tx.mu.Unlock()
			return fmt.Errorf("invalid %s posting key", bucket)
		}
		id := binary.BigEndian.Uint64(key[len(prefix):])
		tx.mu.Unlock()
		if !withValue {
			value = nil
		}
		if err := visit(id, value); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("pagestore: scan bucket %q: %w", bucket, err)
		}
	}
}
