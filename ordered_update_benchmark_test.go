package latticedb

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
	"github.com/mrchypark/latticedb-go/internal/store"
)

// Run with: go test -run '^$' -bench '^BenchmarkOrderedUpdateDisk$' -benchtime=1x -count=3 -benchmem
// One operation creates 1,000 nodes in a fresh disk-backed database. Each
// grouped command's latency is the full call duration until the group returns.
func BenchmarkOrderedUpdateDisk(b *testing.B) {
	const commands = 1000
	for _, grouped := range []bool{false, true} {
		name := "sequential"
		if grouped {
			name = "ordered_32"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.StopTimer()
			latencies := make([]time.Duration, 0, commands*b.N)
			var elapsed time.Duration
			for iteration := 0; iteration < b.N; iteration++ {
				path := filepath.Join(b.TempDir(), "bench-db")
				db, err := Open(path, OpenOptions{Create: true, Durability: DurabilityStandard})
				if err != nil {
					b.Fatal(err)
				}
				isPage, err := pagestore.IsFile(store.DirectoryDatabaseFiles(path).State)
				if err != nil || !isPage {
					b.Fatalf("disk page backend: %v, %v", isPage, err)
				}
				b.StartTimer()
				iterationStart := time.Now()
				for start := 0; start < commands; {
					count := 1
					if grouped {
						count = min(MaxOrderedUpdateItems, commands-start)
					}
					callbacks := make([]func(*Tx) error, count)
					for j := range callbacks {
						value := int64(start + j)
						callbacks[j] = func(tx *Tx) error {
							_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Document"}, Properties: map[string]Value{"sequence": value, "content": "ordered-update-benchmark"}})
							return err
						}
					}
					begin := time.Now()
					if grouped {
						results, err := db.OrderedUpdate(callbacks)
						if err != nil {
							b.Fatal(err)
						}
						for _, result := range results {
							if result.Outcome != OrderedUpdateCommitted {
								b.Fatalf("item did not commit: %+v", result)
							}
						}
					} else if err := db.Update(callbacks[0]); err != nil {
						b.Fatal(err)
					}
					duration := time.Since(begin)
					for j := 0; j < count; j++ {
						latencies = append(latencies, duration)
					}
					start += count
				}
				elapsed += time.Since(iterationStart)
				b.StopTimer()
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
			}
			slices.Sort(latencies)
			for _, percentile := range []int{50, 95, 99} {
				index := (percentile*len(latencies)+99)/100 - 1
				b.ReportMetric(float64(latencies[index].Nanoseconds())/1000, fmt.Sprintf("p%d-us/cmd", percentile))
			}
			b.ReportMetric(float64(len(latencies))/elapsed.Seconds(), "cmd/s")
		})
	}
}
