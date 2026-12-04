//go:build darwin || linux

package latticedb

import (
	"syscall"
	"testing"
)

func graphBenchmarkCPUTime() int64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	return (int64(usage.Utime.Sec)+int64(usage.Stime.Sec))*1e9 + (int64(usage.Utime.Usec)+int64(usage.Stime.Usec))*1e3
}

func BenchmarkReadLookupCPU(b *testing.B) {
	db := benchmarkDB(b)
	b.ReportAllocs()
	b.ResetTimer()
	start := graphBenchmarkCPUTime()
	for i := 0; i < b.N; i++ {
		if err := db.View(func(tx *Tx) error {
			_, err := tx.GetNode(500)
			return err
		}); err != nil {
			b.Fatal(err)
		}
	}
	end := graphBenchmarkCPUTime()
	b.StopTimer()
	if start > 0 && end >= start {
		b.ReportMetric(float64(end-start)/float64(b.N), "cpu-ns/op")
	}
}
