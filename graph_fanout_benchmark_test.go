package latticedb

import (
	"path/filepath"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/store"
)

// BenchmarkGraphTypedFanoutDisk measures the graph path where a low type
// selectivity and a high source degree make posting choice matter.
func BenchmarkGraphTypedFanoutDisk(b *testing.B) {
	const fanout = 4096
	path := filepath.Join(b.TempDir(), "graph-fanout.ltdb")
	db, err := Open(path, OpenOptions{Create: true})
	if err != nil {
		b.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		hub, err := tx.CreateNode(CreateNodeOptions{})
		if err != nil {
			return err
		}
		if hub.ID != 1 {
			b.Fatalf("hub id = %d, want 1", hub.ID)
		}
		targets := make([]uint64, fanout)
		for i := range targets {
			target, err := tx.CreateNode(CreateNodeOptions{})
			if err != nil {
				return err
			}
			targets[i] = target.ID
		}
		for i, target := range targets {
			kind := "COLD"
			if i%2 == 0 {
				kind = "HOT"
			}
			if _, err := tx.CreateEdge(hub.ID, target, kind, CreateEdgeOptions{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db, err = Open(path, OpenOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	for _, tc := range []struct {
		name  string
		query string
		rows  int
	}{
		{"typed_low_selectivity", `MATCH (a)-[:HOT]->(b) WHERE id(a) = 1 RETURN id(b) AS id`, fanout / 2},
		{"all_types", `MATCH (a)-[]->(b) WHERE id(a) = 1 RETURN id(b) AS id`, fanout},
	} {
		b.Run(tc.name, func(b *testing.B) {
			store.ResetPageGraphScanMetrics()
			store.SetPageGraphScanMetricsEnabled(true)
			result, err := db.Query(tc.query, nil)
			scanMetrics := store.SnapshotPageGraphScanMetrics()
			store.SetPageGraphScanMetricsEnabled(false)
			store.ResetPageGraphScanMetrics()
			if err != nil || len(result.Rows) != tc.rows {
				b.Fatalf("warm rows=%d want=%d err=%v", len(result.Rows), tc.rows, err)
			}
			digest := graphBenchmarkDigest(result)
			edgeDecodePerResult := float64(scanMetrics.EdgesDecoded) / float64(tc.rows)
			unnecessary := uint64(0)
			if scanMetrics.EdgesDecoded > uint64(tc.rows) {
				unnecessary = scanMetrics.EdgesDecoded - uint64(tc.rows)
			}
			unnecessaryRatio := float64(unnecessary) / float64(max(scanMetrics.EdgesDecoded, 1))
			b.ReportAllocs()
			b.ResetTimer()
			run := startGraphBenchmarkRun(b)
			for range b.N {
				start := run.begin()
				result, err := db.Query(tc.query, nil)
				if err != nil || len(result.Rows) != tc.rows {
					b.Fatalf("rows=%d err=%v", len(result.Rows), err)
				}
				run.end(start)
			}
			run.report(b, b.Elapsed(), uint64(tc.rows), uint64(tc.rows))
			b.ReportMetric(float64(digest&((1<<53)-1)), "answer-digest-53")
			b.ReportMetric(float64(len(result.Rows)), "expected-rows")
			b.ReportMetric(float64(scanMetrics.EdgesDecoded), "warm-edges-decoded")
			if scanMetrics.TypedPostings != 0 {
				b.ReportMetric(float64(scanMetrics.TypeMatches)/float64(scanMetrics.TypedPostings), "typed-posting-match-ratio")
			}
			b.ReportMetric(edgeDecodePerResult, "edge-decode-per-result")
			b.ReportMetric(unnecessaryRatio, "unnecessary-edge-decode-ratio")
		})
	}
}
