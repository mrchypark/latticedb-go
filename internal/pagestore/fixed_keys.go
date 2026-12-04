//go:build aix || android || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package pagestore

import "encoding/binary"

// PutUint64 writes a big-endian uint64 key without allocating a temporary slice.
func (tx *Tx) PutUint64(bucket string, id uint64, value []byte) error {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], id)
	return tx.Put(bucket, key[:], value)
}

// DeleteUint64 deletes a big-endian uint64 key without allocating a slice.
func (tx *Tx) DeleteUint64(bucket string, id uint64) error {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], id)
	return tx.Delete(bucket, key[:])
}

// PutUint64Pair writes a two-uint64 key without allocating a temporary slice.
func (tx *Tx) PutUint64Pair(bucket string, first, second uint64, value []byte) error {
	var key [16]byte
	binary.BigEndian.PutUint64(key[:8], first)
	binary.BigEndian.PutUint64(key[8:], second)
	return tx.Put(bucket, key[:], value)
}

// DeleteUint64Pair deletes a two-uint64 key without allocating a temporary key.
func (tx *Tx) DeleteUint64Pair(bucket string, first, second uint64) error {
	var key [16]byte
	binary.BigEndian.PutUint64(key[:8], first)
	binary.BigEndian.PutUint64(key[8:], second)
	return tx.Delete(bucket, key[:])
}
