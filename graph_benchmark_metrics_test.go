package latticedb

import (
	"fmt"
	"hash/fnv"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func graphBenchmarkDigest(result QueryResult) uint64 {
	h := fnv.New64a()
	for _, column := range result.Columns {
		_, _ = fmt.Fprintf(h, "%d:%s", len(column), column)
	}
	for _, row := range result.Rows {
		keys := make([]string, 0, len(row))
		for key := range row {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			_, _ = fmt.Fprintf(h, "|%d:%s=%T:%v", len(key), key, row[key], row[key])
		}
		_, _ = fmt.Fprint(h, strings.Repeat(";", 1))
	}
	return h.Sum64()
}

type graphBenchmarkRun struct {
	enabled   bool
	started   time.Time
	samples   []time.Duration
	sampleMu  sync.Mutex
	cpuStart  int64
	memBefore runtime.MemStats
	stop      chan struct{}
	done      chan struct{}
	peakHeap  atomic.Uint64
	deadline  time.Duration
	onTime    atomic.Uint64
}

func startGraphBenchmarkRun(b *testing.B) *graphBenchmarkRun {
	if b != nil {
		b.StopTimer()
		runtime.GC()
		b.StartTimer()
	}
	run := &graphBenchmarkRun{
		enabled:  os.Getenv("LATTICEDB_GRAPH_METRICS") == "1",
		cpuStart: graphBenchmarkCPUTime(),
	}
	if run.enabled {
		run.samples = make([]time.Duration, 0, b.N)
		runtime.ReadMemStats(&run.memBefore)
		run.peakHeap.Store(run.memBefore.HeapAlloc)
		run.deadline = time.Second
		run.stop = make(chan struct{})
		run.done = make(chan struct{})
		go func() {
			defer close(run.done)
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			var stats runtime.MemStats
			for {
				select {
				case <-run.stop:
					return
				case <-ticker.C:
					runtime.ReadMemStats(&stats)
					for {
						peak := run.peakHeap.Load()
						if stats.HeapAlloc <= peak || run.peakHeap.CompareAndSwap(peak, stats.HeapAlloc) {
							break
						}
					}
				}
			}
		}()
	}
	return run
}

func (run *graphBenchmarkRun) begin() time.Time {
	if run.enabled {
		return time.Now()
	}
	return time.Time{}
}

func (run *graphBenchmarkRun) end(start time.Time) {
	if start.IsZero() {
		return
	}
	duration := time.Since(start)
	run.sampleMu.Lock()
	run.samples = append(run.samples, duration)
	run.sampleMu.Unlock()
	if run.deadline > 0 && duration <= run.deadline {
		run.onTime.Add(1)
	}
}

func (run *graphBenchmarkRun) report(b *testing.B, elapsed time.Duration, rows, edges uint64) {
	graphBenchmarkReportRun(b, run, elapsed, rows, edges)
}

func (run *graphBenchmarkRun) duration() time.Duration {
	run.sampleMu.Lock()
	defer run.sampleMu.Unlock()
	var total time.Duration
	for _, sample := range run.samples {
		total += sample
	}
	return total
}

func graphBenchmarkReportRun(b *testing.B, run *graphBenchmarkRun, elapsed time.Duration, rows, edges uint64) (float64, float64) {
	if run.stop != nil {
		close(run.stop)
		<-run.done
	}
	b.StopTimer()
	cpuEnd := graphBenchmarkCPUTime()
	if !run.enabled {
		if run.cpuStart > 0 && cpuEnd >= run.cpuStart {
			b.ReportMetric(float64(cpuEnd-run.cpuStart)/float64(b.N), "cpu-ns/op")
		}
		return 0, 0
	}
	if len(run.samples) == 0 || elapsed <= 0 {
		return 0, 0
	}
	slices.Sort(run.samples)
	percentile := func(p float64) time.Duration {
		index := int(float64(len(run.samples)-1) * p)
		return run.samples[index]
	}
	b.ReportMetric(float64(percentile(0.50)), "p50-ns")
	b.ReportMetric(float64(percentile(0.95)), "p95-ns")
	b.ReportMetric(float64(percentile(0.99)), "p99-ns")
	b.ReportMetric(float64(run.samples[len(run.samples)-1]), "max-ns")
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
	b.ReportMetric(float64(rows)*float64(b.N)/elapsed.Seconds(), "rows/s")
	b.ReportMetric(float64(edges)*float64(b.N)/elapsed.Seconds(), "edges/s")
	if run.deadline > 0 {
		b.ReportMetric(float64(run.onTime.Load())/float64(b.N), "on-time-ratio")
	}
	if run.cpuStart > 0 && cpuEnd >= run.cpuStart {
		cpu := cpuEnd - run.cpuStart
		b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
		b.ReportMetric(float64(cpu)/float64(elapsed), "cores-used")
	}
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	b.ReportMetric(float64(run.peakHeap.Load()), "peak-heap-B")
	b.ReportMetric(float64(memAfter.TotalAlloc-run.memBefore.TotalAlloc)/float64(b.N), "alloc-B/op")
	b.ReportMetric(float64(memAfter.Mallocs-run.memBefore.Mallocs)/float64(b.N), "alloc-objects/op")
	b.ReportMetric(float64(memAfter.NumGC-run.memBefore.NumGC)/float64(b.N), "gc/op")
	b.ReportMetric(float64(memAfter.PauseTotalNs-run.memBefore.PauseTotalNs)/float64(b.N), "gc-pause-ns/op")
	if peakRSS, fileRSS, anonRSS, ok := graphProcessMemory(); ok {
		b.ReportMetric(float64(peakRSS), "process-peak-rss-B")
		b.ReportMetric(float64(fileRSS), "file-resident-B")
		b.ReportMetric(float64(anonRSS), "anon-resident-B")
	}
	return float64(percentile(0.50)), float64(run.peakHeap.Load())
}

func graphBenchmarkReportDurations(b *testing.B, samples []time.Duration, _ time.Duration, label string) {
	if len(samples) == 0 {
		return
	}
	slices.Sort(samples)
	percentile := func(p float64) time.Duration {
		return samples[int(float64(len(samples)-1)*p)]
	}
	b.ReportMetric(float64(percentile(0.50)), label+"-p50-ns")
	b.ReportMetric(float64(percentile(0.95)), label+"-p95-ns")
	b.ReportMetric(float64(percentile(0.99)), label+"-p99-ns")
	b.ReportMetric(float64(samples[len(samples)-1]), label+"-max-ns")
	var measured time.Duration
	for _, sample := range samples {
		measured += sample
	}
	if measured > 0 {
		b.ReportMetric(float64(len(samples))/measured.Seconds(), label+"-ops/s")
	}
}
