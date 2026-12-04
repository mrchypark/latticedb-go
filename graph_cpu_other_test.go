//go:build !darwin && !linux

package latticedb

func graphBenchmarkCPUTime() int64 { return 0 }
