package latticedb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func benchmarkDiskTreeSize(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	if !info.IsDir() {
		return uint64(info.Size()), nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return 0, err
	}
	var total uint64
	for _, entry := range entries {
		size, err := benchmarkDiskTreeSize(filepath.Join(path, entry.Name()))
		if err != nil {
			return 0, err
		}
		total += size
	}
	return total, nil
}

func BenchmarkGraphGoalDiskFootprint(b *testing.B) {
	const nodes = 100_000
	path := filepath.Join(b.TempDir(), "disk-footprint.ltdb")
	db, err := Open(path, OpenOptions{Create: true})
	if err != nil {
		b.Fatal(err)
	}
	var previous uint64
	for start := 0; start < nodes; start += 1000 {
		end := min(start+1000, nodes)
		if err := db.Update(func(tx *Tx) error {
			for index := start; index < end; index++ {
				node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Goal"}, Properties: map[string]Value{"rank": int64(index)}})
				if err != nil {
					return err
				}
				if previous != 0 {
					if _, err := tx.CreateEdge(previous, node.ID, "NEXT", CreateEdgeOptions{Properties: map[string]Value{"weight": int64(index)}}); err != nil {
						return err
					}
				}
				previous = node.ID
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	before, err := benchmarkDiskTreeSize(path)
	if err != nil {
		b.Fatal(err)
	}
	db, err = Open(path, OpenOptions{})
	if err != nil {
		b.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		b.Fatal(err)
	}
	query := fmt.Sprintf(`MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) WHERE id(a) = %d RETURN id(c) AS id`, nodes/2)
	if result, err := db.Query(query, nil); !graphBenchmarkGoalRows(result, 1, err) {
		b.Fatalf("compacted query rows=%d err=%v", len(result.Rows), err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	after, err := benchmarkDiskTreeSize(path)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(before), "db-file-before-compact-B")
	b.ReportMetric(float64(after), "db-file-compacted-B")
	b.ReportMetric(float64(after)/float64(nodes), "bytes/node")
	b.ReportMetric(float64(after)/float64(nodes-1), "bytes/edge")
}

func graphBenchmarkGoalRows(result QueryResult, rows int, err error) bool {
	return err == nil && len(result.Rows) == rows
}
