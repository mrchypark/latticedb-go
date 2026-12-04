//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// DeleteChecked validates a present value without copying it, then deletes its
// exact key. check runs while the transaction lock is held and must not retain
// value or call methods on tx.
func (tx *Tx) DeleteChecked(bucket string, key []byte, maxBytes uint64, check func(value []byte) error) error {
	if tx == nil {
		return ErrClosed
	}
	if check == nil {
		return errors.New("pagestore: nil checked delete callback")
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}

	b := tx.tx.Bucket([]byte(bucket))
	var cursor *bolt.Cursor
	var cursorKey, old []byte
	exact := false
	if b != nil {
		if tx.pairCursor == nil || tx.pairBucket != bucket {
			tx.pairCursor, tx.pairBucket = b.Cursor(), bucket
		}
		// Seek rebuilds its path from the current root after every mutation.
		// Share the existing transaction cursor cache and retain its stack.
		cursor = tx.pairCursor
		cursorKey, old = cursor.Seek(key)
		exact = cursorKey != nil && bytes.Equal(cursorKey, key)
		if !exact {
			old = nil
		}
		if exact && old != nil {
			if uint64(len(old)) > maxBytes {
				return fmt.Errorf("%w: bucket %q has %d bytes, limit is %d", ErrValueTooLarge, bucket, len(old), maxBytes)
			}
			if err := check(old); err != nil {
				return err
			}
		}
	}
	if !tx.writable {
		return ErrReadOnly
	}
	if b == nil {
		return nil
	}
	if tx.writeBudgetSet {
		work := tx.mutationWork(bucket, key, nil)
		if tx.savepoint != nil {
			work = addWriteWork(work, tx.mutationWork(bucket, key, old))
		}
		if err := tx.reserveWriteWork(work); err != nil {
			return err
		}
	}
	if tx.savepoint != nil {
		if err := tx.savepoint.record(bucket, key); err != nil {
			return err
		}
	}
	if exact {
		// The cursor is positioned by the one lookup above; never delete Seek's
		// next key when the requested key is missing.
		if err := cursor.Delete(); err != nil {
			return fmt.Errorf("pagestore: delete from bucket %q: %w", bucket, err)
		}
	}
	tx.writeOps++
	return nil
}
