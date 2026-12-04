//go:build !darwin && !linux

package latticedb

func graphProcessMemory() (peakRSS, fileRSS, anonRSS uint64, ok bool) {
	return 0, 0, 0, false
}
