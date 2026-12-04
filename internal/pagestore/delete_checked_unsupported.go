//go:build !aix && !android && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd && !solaris && !windows

package pagestore

func (*Tx) DeleteChecked(string, []byte, uint64, func([]byte) error) error {
	return ErrUnsupportedPlatform
}
