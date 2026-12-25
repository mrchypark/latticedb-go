//go:build !aix && !android && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd && !solaris && !windows

package pagestore

import "context"

type DB struct{}
type Tx struct{}
type Savepoint struct{}

func Open(string, Options) (*DB, error)                       { return nil, ErrUnsupportedPlatform }
func (*DB) Begin(bool) (*Tx, error)                           { return nil, ErrUnsupportedPlatform }
func (*DB) Close() error                                      { return ErrUnsupportedPlatform }
func (*DB) Sync() error                                       { return ErrUnsupportedPlatform }
func (*Tx) Get(string, []byte) ([]byte, error)                { return nil, ErrUnsupportedPlatform }
func (*Tx) Has(string, []byte) (bool, error)                  { return false, ErrUnsupportedPlatform }
func (*Tx) GetBounded(string, []byte, uint64) ([]byte, error) { return nil, ErrUnsupportedPlatform }
func (*Tx) ReadBounded(string, []byte, uint64, func([]byte) error) error {
	return ErrUnsupportedPlatform
}
func (*Tx) ReadBoundedU64(string, uint64, uint64, func([]byte) error) error {
	return ErrUnsupportedPlatform
}
func (*Tx) GetBoundedWithCharge(string, []byte, uint64, func(uint64) error) ([]byte, error) {
	return nil, ErrUnsupportedPlatform
}
func (*Tx) Put(string, []byte, []byte) error       { return ErrUnsupportedPlatform }
func (*Tx) PutOwned(string, []byte, []byte) error  { return ErrUnsupportedPlatform }
func (*Tx) Delete(string, []byte) error            { return ErrUnsupportedPlatform }
func (*Tx) PutUint64(string, uint64, []byte) error { return ErrUnsupportedPlatform }
func (*Tx) DeleteUint64(string, uint64) error      { return ErrUnsupportedPlatform }
func (*Tx) PutUint64Pair(string, uint64, uint64, []byte) error {
	return ErrUnsupportedPlatform
}
func (*Tx) DeleteUint64Pair(string, uint64, uint64) error { return ErrUnsupportedPlatform }
func (*Tx) Scan(context.Context, string, []byte, []byte, func([]byte, []byte) error) error {
	return ErrUnsupportedPlatform
}
func (*Tx) ScanKeys(context.Context, string, []byte, []byte, func([]byte) error) error {
	return ErrUnsupportedPlatform
}
func (*Tx) ScanPairIDs(context.Context, string, []byte, []byte, func(uint64) error) error {
	return ErrUnsupportedPlatform
}
func (*Tx) ScanPairIDsValue(context.Context, string, []byte, []byte, func(uint64, []byte) error) error {
	return ErrUnsupportedPlatform
}
func (*Tx) Commit() error                             { return ErrUnsupportedPlatform }
func (*Tx) Rollback() error                           { return ErrUnsupportedPlatform }
func (*Tx) SetWriteBudget(uint64) error               { return ErrUnsupportedPlatform }
func (*Tx) BeginSavepoint(uint64) (*Savepoint, error) { return nil, ErrUnsupportedPlatform }
func (*Savepoint) Commit() error                      { return ErrUnsupportedPlatform }
func (*Savepoint) Rollback() error                    { return ErrUnsupportedPlatform }
func (*Tx) BufferedBytes() (uint64, error)            { return 0, ErrUnsupportedPlatform }

func (*DB) Compact(context.Context) error { return ErrUnsupportedPlatform }

func (*Tx) ScanBounded(context.Context, string, []byte, []byte, uint64, func([]byte, []byte) error) error {
	return ErrUnsupportedPlatform
}

func (*Tx) ScanKeysWithCharge(context.Context, string, []byte, []byte, uint64, func(uint64) error, func([]byte) error) error {
	return ErrUnsupportedPlatform
}

func (*Tx) ScanKeysReverse(context.Context, string, []byte, []byte, func([]byte) error) error {
	return ErrUnsupportedPlatform
}

func (*Tx) ScanKeysReverseWithCharge(context.Context, string, []byte, []byte, uint64, func(uint64) error, func([]byte) error) error {
	return ErrUnsupportedPlatform
}

func (*Tx) ReadPairBounded(string, []byte, []byte, uint64, func([]byte, []byte) error) error {
	return ErrUnsupportedPlatform
}
