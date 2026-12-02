//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import (
	"bytes"
	"fmt"
)

// Savepoint retains before-images for one writable transaction. Its limit
// bounds retained journal payloads plus conservative entry allowances. A
// rollback retains its charged amount until the outer transaction finishes.
type Savepoint struct {
	tx          *Tx
	limit, used uint64
	entries     map[undoKey]undoEntry
	buckets     map[string]bool
	active      bool
}

type undoKey struct {
	bucket string
	key    string
}

type undoEntry struct {
	value  []byte
	exists bool
}

const undoBucketOverhead uint64 = 64
const undoEntryOverhead uint64 = 128

// BeginSavepoint starts one bounded undo savepoint for a writable transaction.
// A transaction can have only one active savepoint. Limit also includes charged
// journals retained by earlier savepoint rollbacks in this transaction.
func (tx *Tx) BeginSavepoint(limit uint64) (*Savepoint, error) {
	if tx == nil {
		return nil, ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, err
	}
	if !tx.writable {
		return nil, ErrReadOnly
	}
	if tx.savepoint != nil {
		return nil, ErrSavepointActive
	}
	if tx.savepointRetained > limit {
		return nil, ErrSavepointLimit
	}
	sp := &Savepoint{
		tx:      tx,
		limit:   limit,
		entries: make(map[undoKey]undoEntry),
		buckets: make(map[string]bool),
		active:  true,
	}
	tx.savepoint = sp
	return sp, nil
}

func (sp *Savepoint) record(bucket string, key []byte) error {
	if !sp.active || sp.tx.savepoint != sp {
		return ErrClosed
	}
	name := bucket
	entryKey := undoKey{bucket: name, key: string(key)}
	if _, ok := sp.entries[entryKey]; ok {
		return nil
	}
	newBucket := false
	if _, ok := sp.buckets[name]; !ok {
		newBucket = true
	}
	b := sp.tx.tx.Bucket([]byte(name))
	var value []byte
	exists := false
	if b != nil {
		value = b.Get(key)
		exists = value != nil
	}
	if sp.used > sp.limit || sp.tx.savepointRetained > sp.limit-sp.used {
		return ErrSavepointLimit
	}
	parts := []uint64{undoEntryOverhead, uint64(len(name)), uint64(len(key)), uint64(len(value))}
	if newBucket {
		parts = append(parts, undoBucketOverhead, uint64(len(name)))
	}
	cost, ok := undoJournalCost(sp.limit-sp.tx.savepointRetained-sp.used, parts...)
	if !ok {
		return ErrSavepointLimit
	}
	if newBucket {
		sp.buckets[name] = b != nil
	}
	// bbolt retains values passed to Put through the outer transaction commit.
	// Keep this private clone immutable so rollback can safely pass it to bbolt.
	sp.entries[entryKey] = undoEntry{value: bytes.Clone(value), exists: exists}
	sp.used += cost
	return nil
}

func undoJournalCost(limit uint64, parts ...uint64) (uint64, bool) {
	var total uint64
	for _, part := range parts {
		if part > limit-total {
			return 0, false
		}
		total += part
	}
	return total, true
}

// rollback restores the state at savepoint creation and keeps the transaction open.
// Rollback restores the state at savepoint creation and keeps the transaction open.
func (sp *Savepoint) Rollback() error {
	if sp == nil || sp.tx == nil {
		return ErrClosed
	}
	tx := sp.tx
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}
	if !sp.active || tx.savepoint != sp {
		return ErrClosed
	}
	for key, entry := range sp.entries {
		if !sp.buckets[key.bucket] {
			continue
		}
		b := tx.tx.Bucket([]byte(key.bucket))
		if b == nil {
			return fmt.Errorf("pagestore: restore bucket %q: missing", key.bucket)
		}
		var err error
		if entry.exists {
			err = b.Put([]byte(key.key), entry.value)
		} else {
			err = b.Delete([]byte(key.key))
		}
		if err != nil {
			return fmt.Errorf("pagestore: restore bucket %q: %w", key.bucket, err)
		}
	}
	for bucket, existed := range sp.buckets {
		if !existed && tx.tx.Bucket([]byte(bucket)) != nil {
			if err := tx.tx.DeleteBucket([]byte(bucket)); err != nil {
				return fmt.Errorf("pagestore: remove restored bucket %q: %w", bucket, err)
			}
		}
	}
	tx.pairCursor, tx.pairBucket = nil, ""
	// bbolt retains the cloned values passed above until the outer transaction
	// commits or rolls back. Keep the whole conservative journal charge reserved.
	tx.savepointRetained += sp.used
	sp.close()
	return nil
}

// Commit keeps changes made after the savepoint and releases its journal.
func (sp *Savepoint) Commit() error {
	if sp == nil || sp.tx == nil {
		return ErrClosed
	}
	tx := sp.tx
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}
	if !sp.active || tx.savepoint != sp {
		return ErrClosed
	}
	sp.close()
	return nil
}

func (sp *Savepoint) close() {
	sp.active = false
	sp.entries = nil
	sp.buckets = nil
	sp.tx.savepoint = nil
}
