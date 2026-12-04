//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

// Package pagestore provides a small transactional, disk-backed ordered key/value store.
package pagestore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

const defaultSnapshotWriteLimit int64 = 16 << 20
const initialMmapSize int64 = 1 << 20

// DB is a single bbolt database. Transactions must not be used concurrently.
type DB struct {
	mu       sync.Mutex
	db       *bolt.DB
	path     string
	readOnly bool
	limit    int64
	readers  int
	writers  int
	mapSize  int64
	closed   bool
	cache    recordCache
}

// Open opens or creates the bbolt file at path. It uses a bounded 1 MiB initial
// mapping cushion; on Windows bbolt sizes the file to that mapping on open.
func Open(path string, opts Options) (*DB, error) {
	if path == "" || opts.MaxSnapshotWriteBytes < 0 || (opts.PageSize != 0 && (opts.PageSize < 1024 || opts.PageSize > 65536 || opts.PageSize&(opts.PageSize-1) != 0)) {
		return nil, ErrInvalidOptions
	}
	limit := opts.MaxSnapshotWriteBytes
	if limit == 0 {
		limit = defaultSnapshotWriteLimit
	}
	initialMmap := mappedHeadroom(path, opts.ReadOnly)
	bdb, mapped, err := openBoltWithMmapFallback(path, opts, initialMmap, bolt.Open)
	if err != nil {
		return nil, fmt.Errorf("pagestore: open %q: %w", path, err)
	}
	if opts.PageSize != 0 && bdb.Info().PageSize != opts.PageSize {
		_ = bdb.Close()
		return nil, fmt.Errorf("%w: existing page size differs from requested size", ErrInvalidOptions)
	}
	if !opts.ReadOnly {
		// InitialMmapSize is address space, not allocated file space. Keep bbolt
		// from truncating the file to that speculative mapping size.
		bdb.AllocSize = 0
	}
	mapSize, err := mappedCapacity(path)
	if err != nil {
		_ = bdb.Close()
		return nil, fmt.Errorf("pagestore: inspect mmap capacity: %w", err)
	}
	if mapSize < mapped {
		mapSize = mapped
	}
	return &DB{db: bdb, path: path, readOnly: opts.ReadOnly, limit: limit, mapSize: mapSize, cache: recordCache{limit: opts.CacheBytes}}, nil
}

type boltOpenFunc func(string, os.FileMode, *bolt.Options) (*bolt.DB, error)

// Extra virtual mapping space is an optimization. Fall back to bbolt's base
// mapping policy when an address-space limit rejects the speculative reserve.
func openBoltWithMmapFallback(path string, opts Options, requested int64, open boltOpenFunc) (*bolt.DB, int64, error) {
	bdb, err := open(path, 0o600, &bolt.Options{ReadOnly: opts.ReadOnly, Timeout: 100 * time.Millisecond, InitialMmapSize: int(requested), PageSize: opts.PageSize})
	if err == nil || requested <= initialMmapSize {
		return bdb, requested, err
	}
	bdb, baseErr := open(path, 0o600, &bolt.Options{ReadOnly: opts.ReadOnly, Timeout: 100 * time.Millisecond, InitialMmapSize: int(initialMmapSize), PageSize: opts.PageSize})
	if baseErr != nil {
		return nil, initialMmapSize, err
	}
	return bdb, initialMmapSize, nil
}

// mappedHeadroom keeps one additional mapping step available on 64-bit Unix.
// The engine holds a long-lived read transaction, so bbolt cannot remap safely
// once the conservative snapshot-growth reservation reaches the mapping edge.
// Windows may expand the physical file to InitialMmapSize, so it keeps the
// small-buffer behavior from the bbolt platform rules.
func mappedHeadroom(path string, readOnly bool) int64 {
	if readOnly || runtime.GOOS == "windows" || strconv.IntSize < 64 {
		return initialMmapSize
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() <= initialMmapSize {
		return initialMmapSize
	}
	capacity := mmapSizeFor(info.Size())
	if capacity > int64(^uint64(0)>>1) {
		return initialMmapSize
	}
	// Small stores can cross their power-of-two mapping boundary during the
	// benchmarked mixed workload. Two spare steps keep the conservative
	// full-page reservation from rejecting otherwise bounded writes.
	steps := 1
	if capacity <= 32<<20 {
		steps = 2
	}
	return capacity << steps
}

// Begin opens a read snapshot or a writable transaction.
func (db *DB) Begin(writable bool) (*Tx, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, ErrClosed
	}
	if writable && db.readOnly {
		return nil, ErrReadOnly
	}
	if writable && db.writers != 0 {
		return nil, ErrWriterActive
	}
	bt, err := db.db.Begin(writable)
	if err != nil {
		return nil, fmt.Errorf("pagestore: begin: %w", err)
	}
	tx := &Tx{db: db, tx: bt, writable: writable, baseSize: bt.Size()}
	if writable {
		db.writers++
	} else {
		db.readers++
	}
	return tx, nil
}

// Close closes the database once every transaction has ended.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	if db.readers != 0 || db.writers != 0 {
		return ErrActiveTransactions
	}
	if err := db.db.Close(); err != nil {
		return fmt.Errorf("pagestore: close: %w", err)
	}
	db.closed = true
	db.cache.clear()
	return nil
}

// Tx serializes access to its bbolt transaction. Scans release the mutex
// between owned records so callbacks can perform nested reads or writes.
type Tx struct {
	pairCursor       *bolt.Cursor
	pairBucket       string
	readCursors      map[string]*bolt.Cursor
	mu               sync.Mutex
	db               *DB
	tx               *bolt.Tx
	writable         bool
	closed           bool
	baseSize         int64
	writeBytes       int64
	writeOps         int64
	writeBudgetLimit uint64
	writeBudgetUsed  uint64
	writeBudgetSet   bool
	savepoint        *Savepoint
	// savepointRetained conservatively accounts for rollback before-images
	// retained by bbolt until this physical transaction ends.
	savepointRetained uint64
}

func (tx *Tx) check() error {
	if tx == nil || tx.closed || tx.tx == nil {
		return ErrClosed
	}
	return nil
}

// SetWriteBudget bounds conservative physical write work for this transaction.
// The charge includes payload and B-tree page allowances. It is an admission
// budget, not an exact bound on bbolt's dirty memory. It must be set before
// the first mutation and is never refunded before the transaction finishes.
func (tx *Tx) SetWriteBudget(limit uint64) error {
	if tx == nil {
		return ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}
	if !tx.writable {
		return ErrReadOnly
	}
	if tx.writeBudgetSet || tx.writeBytes != 0 || tx.writeOps != 0 {
		return errors.New("pagestore: write budget must be set before mutation")
	}
	tx.writeBudgetLimit = limit
	tx.writeBudgetSet = true
	return nil
}

func (tx *Tx) reserveWriteWork(cost uint64) error {
	if !tx.writeBudgetSet {
		return nil
	}
	if tx.writeBudgetUsed > tx.writeBudgetLimit || cost > tx.writeBudgetLimit-tx.writeBudgetUsed {
		return ErrWriteLimit
	}
	tx.writeBudgetUsed += cost
	return nil
}

func (tx *Tx) mutationWork(bucket string, key, value []byte) uint64 {
	pageBytes := uint64(tx.db.db.Info().PageSize)
	return addWriteWork(addWriteWork(addWriteWork(uint64(len(bucket)), uint64(len(key))), uint64(len(value))), addWriteWork(pageBytes, pageBytes))
}

func (tx *Tx) bucketWork(bucket string) uint64 {
	return addWriteWork(uint64(len(bucket)), uint64(tx.db.db.Info().PageSize))
}

func addWriteWork(total, next uint64) uint64 {
	if next > ^uint64(0)-total {
		return ^uint64(0)
	}
	return total + next
}

// Get returns an owned copy of the value. A missing bucket or key returns nil.
func (tx *Tx) Get(bucket string, key []byte) ([]byte, error) {
	if tx == nil {
		return nil, ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.check(); err != nil {
		return nil, err
	}
	var ck recordCacheKey
	if !tx.writable && tx.db.cache.limit != 0 {
		ck = recordCacheKey{generation: tx.tx.ID(), bucket: bucket, key: string(key)}
		if value, ok := tx.db.cache.get(ck); ok {
			return value, nil
		}
	}
	value, found := tx.getLocked(bucket, key)
	if !found {
		return nil, nil
	}
	if !tx.writable && tx.db.cache.limit != 0 {
		tx.db.cache.put(ck, value)
	}
	return bytes.Clone(value), nil
}

// Put creates bucket if needed and copies key and value into the transaction.
func (tx *Tx) Put(bucket string, key, value []byte) error {
	return tx.put(bucket, key, value, false)
}

// PutOwned copies key and takes ownership of value until the transaction ends.
// The caller must not modify or reuse value after this call.
func (tx *Tx) PutOwned(bucket string, key, value []byte) error {
	return tx.put(bucket, key, value, true)
}

func (tx *Tx) put(bucket string, key, value []byte, owned bool) error {
	if tx == nil {
		return ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.check(); err != nil {
		return err
	}
	if !tx.writable {
		return ErrReadOnly
	}
	if len(key) == 0 {
		return bolt.ErrKeyRequired
	}
	if len(key) > bolt.MaxKeySize {
		return bolt.ErrKeyTooLarge
	}
	if int64(len(value)) > bolt.MaxValueSize {
		return bolt.ErrValueTooLarge
	}
	b := tx.tx.Bucket([]byte(bucket))
	if tx.writeBudgetSet {
		work := tx.mutationWork(bucket, key, value)
		if b == nil {
			work = addWriteWork(work, tx.bucketWork(bucket))
		}
		if tx.savepoint != nil {
			if b == nil {
				work = addWriteWork(work, tx.bucketWork(bucket))
			} else {
				work = addWriteWork(work, tx.mutationWork(bucket, key, b.Get(key)))
			}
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
	if b == nil {
		var err error
		b, err = tx.tx.CreateBucketIfNotExists([]byte(bucket))
		if err != nil {
			return fmt.Errorf("pagestore: create bucket %q: %w", bucket, err)
		}
	}
	// bbolt copies the key itself, but retains the value until commit.
	if !owned {
		value = bytes.Clone(value)
	}
	if err := b.Put(key, value); err != nil {
		return fmt.Errorf("pagestore: put in bucket %q: %w", bucket, err)
	}
	if int64(len(key))+int64(len(value)) > int64(^uint64(0)>>1)-tx.writeBytes {
		tx.writeBytes = int64(^uint64(0) >> 1)
	} else {
		tx.writeBytes += int64(len(key)) + int64(len(value))
	}
	tx.writeOps++
	return nil
}

// Delete removes key. Deleting a missing bucket or key succeeds.
func (tx *Tx) Delete(bucket string, key []byte) error {
	if tx == nil {
		return ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.check(); err != nil {
		return err
	}
	if !tx.writable {
		return ErrReadOnly
	}
	b := tx.tx.Bucket([]byte(bucket))
	if b == nil {
		return nil
	}
	if tx.writeBudgetSet {
		work := tx.mutationWork(bucket, key, nil)
		if tx.savepoint != nil {
			work = addWriteWork(work, tx.mutationWork(bucket, key, b.Get(key)))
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
	if err := b.Delete(key); err != nil {
		return fmt.Errorf("pagestore: delete from bucket %q: %w", bucket, err)
	}
	tx.writeOps++
	return nil
}

// Scan visits keys in bytewise order in [start,end), with nil bounds unbounded.
// Callback key/value slices own their bytes and remain valid after the
// callback returns. Returning io.EOF stops normally;
// any other callback error is returned wrapped. A callback may call Get.
func (tx *Tx) Scan(ctx context.Context, bucket string, start, end []byte, visit func([]byte, []byte) error) error {
	return tx.ScanBounded(ctx, bucket, start, end, ^uint64(0), visit)
}

// ScanBounded is Scan with a per-record key plus value byte limit checked before copying.
func (tx *Tx) ScanBounded(ctx context.Context, bucket string, start, end []byte, maxBytes uint64, visit func([]byte, []byte) error) error {
	if ctx == nil {
		return errors.New("pagestore: nil scan context")
	}
	if visit == nil {
		return errors.New("pagestore: nil scan callback")
	}
	if tx == nil {
		return ErrClosed
	}
	// A read-only bbolt snapshot cannot invalidate this scan's private cursor.
	if !tx.writable {
		return tx.scanReadOnly(ctx, bucket, start, end, maxBytes, visit)
	}
	seek, inclusive := start, true
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, value, err := tx.scanEntry(bucket, seek, end, inclusive, maxBytes)
		if err != nil {
			return err
		}
		if key == nil || end != nil && bytes.Compare(key, end) >= 0 {
			return nil
		}
		if err := visit(key, value); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("pagestore: scan bucket %q: %w", bucket, err)
		}
		seek, inclusive = key, false
	}
}

func (tx *Tx) scanReadOnly(ctx context.Context, bucket string, start, end []byte, maxBytes uint64, visit func([]byte, []byte) error) error {
	var cursor *bolt.Cursor
	var seek []byte
	reseek := false
	first := true
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx.mu.Lock()
		if err := tx.check(); err != nil {
			tx.mu.Unlock()
			return err
		}
		var key, value []byte
		if first {
			b := tx.tx.Bucket([]byte(bucket))
			if b != nil {
				cursor = b.Cursor()
				if start == nil {
					key, value = cursor.First()
				} else {
					key, value = cursor.Seek(start)
				}
			}
			first = false
		} else if cursor != nil {
			if reseek {
				key, value = cursor.Seek(seek)
				if bytes.Equal(key, seek) {
					key, value = cursor.Next()
				}
			} else {
				key, value = cursor.Next()
			}
		}
		if key == nil || end != nil && bytes.Compare(key, end) >= 0 {
			tx.mu.Unlock()
			return nil
		}
		if uint64(len(key))+uint64(len(value)) > maxBytes {
			tx.mu.Unlock()
			return fmt.Errorf("%w: scan bucket %q record exceeds %d bytes", ErrValueTooLarge, bucket, maxBytes)
		}
		key, value = bytes.Clone(key), bytes.Clone(value)
		original := string(key)
		tx.mu.Unlock()
		if err := visit(key, value); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("pagestore: scan bucket %q: %w", bucket, err)
		}
		reseek = string(key) != original
		seek = key
	}
}

func (tx *Tx) scanEntry(bucket string, seek, end []byte, inclusive bool, maxBytes uint64) ([]byte, []byte, error) {
	if tx == nil {
		return nil, nil, ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, nil, err
	}
	b := tx.tx.Bucket([]byte(bucket))
	if b == nil {
		return nil, nil, nil
	}
	c := b.Cursor()
	var key, value []byte
	if seek == nil {
		key, value = c.First()
	} else {
		key, value = c.Seek(seek)
		if !inclusive && bytes.Equal(key, seek) {
			key, value = c.Next()
		}
	}
	if key == nil || end != nil && bytes.Compare(key, end) >= 0 {
		return nil, nil, nil
	}
	if uint64(len(key))+uint64(len(value)) > maxBytes {
		return nil, nil, fmt.Errorf("%w: scan bucket %q record exceeds %d bytes", ErrValueTooLarge, bucket, maxBytes)
	}
	return bytes.Clone(key), bytes.Clone(value), nil
}

// Commit atomically commits a writable transaction. A snapshot growth error
// leaves the transaction open so the caller can close readers and retry.
func (tx *Tx) Commit() error {
	if tx == nil {
		return ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.check(); err != nil {
		return err
	}
	if !tx.writable {
		return ErrReadOnly
	}
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.db.closed {
		return ErrClosed
	}
	if tx.db.readers > 0 {
		if tx.writeBytes > tx.db.limit {
			return ErrSnapshotWriteLimit
		}
		// Reserve a full rewrite of every existing page (including the worst-case
		// dirty B-tree paths), staged payload, one leaf-page allowance and one
		// cascading branch-page allowance per mutation, plus full old-page-ID
		// freelist accounting and fixed bucket metadata. The full existing-page
		// reserve also covers pending pages held by snapshots. This may reject a
		// transaction that fits, but avoids relying on bbolt's private spill plan.
		pageSize := int64(tx.db.db.Info().PageSize)
		growth := tx.baseSize + tx.writeBytes + (2*tx.writeOps+8)*pageSize
		if growth < tx.baseSize || tx.baseSize > tx.db.mapSize-growth {
			return fmt.Errorf("%w: base=%d growth=%d map=%d", ErrSnapshotGrowth, tx.baseSize, growth, tx.db.mapSize)
		}
	}
	if err := tx.tx.Commit(); err != nil {
		tx.finishLocked()
		return fmt.Errorf("pagestore: commit: %w", err)
	}
	// Recover the now-current high-water mark through the public transaction API.
	// bbolt may have remapped during the commit; keep the larger known capacity.
	if current, err := tx.db.db.Begin(false); err == nil {
		if capacity := mmapSizeFor(current.Size()); capacity > tx.db.mapSize {
			tx.db.mapSize = capacity
		}
		_ = current.Rollback()
	}
	tx.finishLocked()
	return nil
}

// Rollback discards all changes and releases the transaction.
func (tx *Tx) Rollback() error {
	if tx == nil {
		return ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.check(); err != nil {
		return err
	}
	err := tx.tx.Rollback()
	tx.db.mu.Lock()
	tx.finishLocked()
	tx.db.mu.Unlock()
	if err != nil {
		return fmt.Errorf("pagestore: rollback: %w", err)
	}
	return nil
}

func (tx *Tx) finishLocked() {
	if tx.closed {
		return
	}
	tx.closed = true
	if tx.savepoint != nil {
		tx.savepoint.active = false
		tx.savepoint = nil
	}
	tx.savepointRetained = 0
	tx.pairCursor = nil
	tx.pairBucket = ""
	tx.tx = nil
	if tx.writable {
		tx.db.writers--
	} else {
		tx.db.readers--
	}
}

// mappedCapacity mirrors bbolt v1.4 mmap sizing when opening an existing file.
func mappedCapacity(path string) (int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return mmapSizeFor(info.Size()), nil
}

func mmapSizeFor(size int64) int64 {
	for capacity := int64(1 << 15); capacity < 1<<30; capacity <<= 1 {
		if size <= capacity {
			return capacity
		}
	}
	const step = int64(1 << 30)
	return ((size + step - 1) / step) * step
}

// Sync flushes the current committed page file. Commits already sync by default.
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if db.readOnly {
		return ErrReadOnly
	}
	return db.db.Sync()
}

// BufferedBytes bounds bulk-import batches by their staged key/value bytes.
func (tx *Tx) BufferedBytes() (uint64, error) {
	if tx == nil {
		return 0, ErrClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return 0, err
	}
	return uint64(tx.writeBytes), nil
}
