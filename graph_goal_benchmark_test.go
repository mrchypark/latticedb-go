package latticedb

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const graphGoalQuery = `MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) WHERE id(a) = 5000 RETURN id(c) AS id`

func graphGoalChain(b *testing.B, nodes int) (*DB, string) {
	b.Helper()
	path := filepath.Join(b.TempDir(), fmt.Sprintf("goal-chain-%d.ltdb", nodes))
	db, err := Open(path, OpenOptions{Create: true})
	if err != nil {
		b.Fatal(err)
	}
	graphGoalSeedChain(b, db, nodes)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db, err = Open(path, OpenOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	return db, path
}

func graphGoalReopen(b *testing.B, path string, opts OpenOptions) *DB {
	b.Helper()
	db, err := Open(path, opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	return db
}

func graphGoalSeedChain(b *testing.B, db *DB, nodes int) {
	b.Helper()
	var previous uint64
	const chunk = 1000
	for start := 0; start < nodes; start += chunk {
		end := min(start+chunk, nodes)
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
}

func graphGoalReportStorage(b *testing.B, path string, nodes, edges int) {
	b.Helper()
	size, err := graphGoalTreeSize(path)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(size), "db-file-B")
	b.ReportMetric(float64(size)/float64(nodes), "bytes/node")
	b.ReportMetric(float64(size)/float64(max(edges, 1)), "bytes/edge")
}

func graphGoalTreeSize(path string) (uint64, error) {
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
		size, err := graphGoalTreeSize(filepath.Join(path, entry.Name()))
		if err != nil {
			return 0, err
		}
		total += size
	}
	return total, nil
}

func graphGoalResultOK(result QueryResult, rows int, err error) bool {
	if err != nil || len(result.Rows) != rows {
		return false
	}
	for _, row := range result.Rows {
		if _, ok := row["id"].(int64); !ok {
			return false
		}
	}
	return true
}

func BenchmarkGraphGoalConcurrency(b *testing.B) {
	const nodes = 10_000
	db, path := graphGoalChain(b, nodes)
	graphGoalReportStorage(b, path, nodes, nodes-1)
	for _, clients := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("clients_%d", clients), func(b *testing.B) {
			if result, err := db.Query(graphGoalQuery, nil); !graphGoalResultOK(result, 1, err) {
				b.Fatalf("warm rows=%d err=%v", len(result.Rows), err)
			}
			b.ResetTimer()
			run := startGraphBenchmarkRun(b)
			var next atomic.Uint64
			var failed atomic.Bool
			var workers sync.WaitGroup
			workers.Add(clients)
			for range clients {
				go func() {
					defer workers.Done()
					for {
						if int(next.Add(1)-1) >= b.N {
							return
						}
						start := run.begin()
						result, err := db.Query(graphGoalQuery, nil)
						run.end(start)
						if !graphGoalResultOK(result, 1, err) {
							failed.Store(true)
							return
						}
					}
				}()
			}
			workers.Wait()
			if failed.Load() {
				b.Fatal("concurrent query produced an invalid result")
			}
			run.report(b, b.Elapsed(), 1, 2)
			b.ReportMetric(float64(clients), "clients")
		})
	}
}

func BenchmarkGraphGoalMixedReadWrite(b *testing.B) {
	db, path := graphGoalChain(b, 10_000)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db = graphGoalReopen(b, path, OpenOptions{WALCheckpointThresholdBytes: ^uint64(0)})
	const readers = 8
	mutations := b.N / 10
	reads := b.N - mutations
	b.ResetTimer()
	run := startGraphBenchmarkRun(b)
	var nextRead atomic.Uint64
	var failed atomic.Bool
	failures := make(chan error, readers+1)
	var workers sync.WaitGroup
	workers.Add(readers + 1)
	go func() {
		defer workers.Done()
		for index := 0; index < mutations; index++ {
			start := run.begin()
			err := db.Update(func(tx *Tx) error {
				return tx.SetProperty(uint64(index%9_000+1), "revision", int64(index))
			})
			run.end(start)
			if err != nil {
				failed.Store(true)
				select {
				case failures <- fmt.Errorf("write: %w", err):
				default:
				}
				return
			}
		}
	}()
	for range readers {
		go func() {
			defer workers.Done()
			for {
				if int(nextRead.Add(1)-1) >= reads {
					return
				}
				start := run.begin()
				result, err := db.Query(graphGoalQuery, nil)
				if !graphGoalResultOK(result, 1, err) {
					failed.Store(true)
					if err == nil {
						err = fmt.Errorf("rows=%d", len(result.Rows))
					}
					select {
					case failures <- fmt.Errorf("read: %w", err):
					default:
					}
				}
				run.end(start)
				if failed.Load() {
					return
				}
			}
		}()
	}
	workers.Wait()
	close(failures)
	if failed.Load() {
		var first error
		for failure := range failures {
			if first == nil {
				first = failure
			}
		}
		b.Fatalf("mixed workload failed: %v", first)
	}
	elapsed := b.Elapsed()
	run.report(b, elapsed, 0, 0)
	b.ReportMetric(float64(reads)/elapsed.Seconds(), "read-ops/s")
	b.ReportMetric(float64(reads)/elapsed.Seconds(), "rows/s")
	b.ReportMetric(2*float64(reads)/elapsed.Seconds(), "edges/s")
	b.ReportMetric(float64(mutations)/elapsed.Seconds(), "write-ops/s")
}

func BenchmarkGraphGoalCommit(b *testing.B) {
	db, path := graphGoalChain(b, 1_000)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db = graphGoalReopen(b, path, OpenOptions{Durability: DurabilityFull, WALCheckpointThresholdBytes: ^uint64(0)})
	b.ResetTimer()
	run := startGraphBenchmarkRun(b)
	for index := range b.N {
		start := run.begin()
		if err := db.Update(func(tx *Tx) error {
			return tx.SetProperty(500, "revision", int64(index))
		}); err != nil {
			b.Fatal(err)
		}
		run.end(start)
	}
	elapsed := b.Elapsed()
	run.report(b, elapsed, 0, 0)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "sync-commits/s")
}

func BenchmarkGraphGoalCheckpoint(b *testing.B) {
	db, _ := graphGoalChain(b, 10_000)
	b.ResetTimer()
	samples := make([]time.Duration, 0, b.N)
	for index := range b.N {
		if err := db.Update(func(tx *Tx) error {
			return tx.SetProperty(500, "checkpoint_revision", int64(index))
		}); err != nil {
			b.Fatal(err)
		}
		start := time.Now()
		if err := db.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		samples = append(samples, time.Since(start))
	}
	b.StopTimer()
	graphBenchmarkReportDurations(b, samples, b.Elapsed(), "checkpoint")
}

func BenchmarkGraphGoalColdOpen(b *testing.B) {
	db, path := graphGoalChain(b, 10_000)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	run := startGraphBenchmarkRun(b)
	for range b.N {
		start := run.begin()
		reopened, err := Open(path, OpenOptions{})
		if err == nil {
			err = reopened.Close()
		}
		run.end(start)
		if err != nil {
			b.Fatal(err)
		}
	}
	graphBenchmarkReportRun(b, run, b.Elapsed(), 0, 0)
}

func BenchmarkGraphGoalRecovery(b *testing.B) {
	template := os.Getenv("LATTICEDB_GOAL_RECOVERY_TEMPLATE")
	if template != "" {
		db, err := Open(filepath.Join(template, "crash.ltdb"), OpenOptions{Create: true})
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Update(func(tx *Tx) error {
			first, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Committed"}})
			if err != nil {
				return err
			}
			second, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Committed"}})
			if err != nil {
				return err
			}
			_, err = tx.CreateEdge(first.ID, second.ID, "WAL", CreateEdgeOptions{})
			return err
		}); err != nil {
			b.Fatal(err)
		}
		tx, err := db.Begin(false)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Uncommitted"}}); err != nil {
			b.Fatal(err)
		}
		os.Exit(0)
	}

	base := b.TempDir()
	templateDir := filepath.Join(base, "template")
	if err := os.MkdirAll(templateDir, 0o700); err != nil {
		b.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^$", "-test.bench=^BenchmarkGraphGoalRecovery$", "-test.benchtime=1x")
	command.Env = append(os.Environ(), "LATTICEDB_GOAL_RECOVERY_TEMPLATE="+templateDir)
	if output, err := command.CombinedOutput(); err != nil {
		b.Fatalf("recovery child: %v\n%s", err, output)
	}
	templatePath := filepath.Join(templateDir, "crash.ltdb")
	b.ResetTimer()
	run := startGraphBenchmarkRun(b)
	for index := range b.N {
		destination := filepath.Join(base, fmt.Sprintf("recovered-%d", index), "crash.ltdb")
		if err := copyGraphGoalTree(templatePath, destination); err != nil {
			b.Fatal(err)
		}
		start := run.begin()
		db, err := Open(destination, OpenOptions{})
		if err == nil {
			err = db.View(func(tx *Tx) error {
				for _, id := range []uint64{1, 2} {
					node, err := tx.GetNode(id)
					if err != nil || node == nil {
						return fmt.Errorf("recovered committed node %d: node=%v err=%w", id, node, err)
					}
				}
				ghosts, err := tx.Query(`MATCH (n:Uncommitted) RETURN id(n) AS id`, nil)
				if err != nil || len(ghosts.Rows) != 0 {
					return fmt.Errorf("recovered rollback state rows=%d err=%w", len(ghosts.Rows), err)
				}
				return nil
			})
		}
		if err == nil {
			err = db.Close()
		}
		run.end(start)
		if err != nil {
			b.Fatal(err)
		}
	}
	graphBenchmarkReportRun(b, run, run.duration(), 0, 0)
}

func copyGraphGoalTree(source, destination string) error {
	info, err := os.Stat(source)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		data, err := os.ReadFile(source)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
			return err
		}
		return os.WriteFile(destination, data, info.Mode().Perm())
	}
	if err := os.MkdirAll(destination, info.Mode().Perm()); err != nil {
		return err
	}
	entries, err := os.ReadDir(source)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := copyGraphGoalTree(filepath.Join(source, entry.Name()), filepath.Join(destination, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func BenchmarkGraphGoalLimitCompliance(b *testing.B) {
	db, _ := graphGoalChain(b, 10_000)
	b.ResetTimer()
	cases := []struct {
		name  string
		query string
		opts  QueryOptions
		valid bool
	}{
		{"rows", `MATCH (a)-[:NEXT]->(b) RETURN id(b) AS id`, QueryOptions{MaxRows: 1}, false},
		{"bytes", `MATCH (a)-[:NEXT]->(b) RETURN a.rank AS rank, b.rank AS rank2`, QueryOptions{MaxBytes: 1024}, false},
		{"work", `MATCH (a)-[:NEXT]->(b) RETURN id(b) AS id`, QueryOptions{MaxWork: 1}, false},
		{"all_allowed", graphGoalQuery, QueryOptions{MaxRows: 1, MaxBytes: 1 << 20, MaxWork: 1 << 20}, true},
	}
	var compliant uint64
	for index := range b.N {
		tc := cases[index%len(cases)]
		_, err := db.QueryContext(b.Context(), tc.query, nil, tc.opts)
		if tc.valid {
			if err == nil {
				compliant++
			}
		} else if errors.Is(err, ErrResourceLimit) {
			compliant++
		}
	}
	b.ReportMetric(float64(compliant)/float64(b.N), "limit-compliance-ratio")
	if compliant != uint64(b.N) {
		b.Fatalf("limit compliance = %d/%d", compliant, b.N)
	}
}

func BenchmarkGraphGoalAnswerMatch(b *testing.B) {
	const nodes = 10_000
	disk, _ := graphGoalChain(b, nodes)
	memory, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = memory.Close() })
	graphGoalSeedChain(b, memory, nodes)

	cases := []struct {
		name  string
		query string
		edges uint64
	}{
		{"one_hop", `MATCH (a)-[:NEXT]->(b) RETURN id(b) AS id ORDER BY id(b)`, nodes - 1},
		{"two_hop", `MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) RETURN id(c) AS id ORDER BY id(c)`, 2*nodes - 3},
		{"anchored_properties", `MATCH (a)-[:NEXT]->(b) WHERE id(a) = 5000 RETURN id(a) AS a, a.rank AS rank, id(b) AS b, b.rank AS rank2`, 1},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			expected, err := memory.Query(tc.query, nil)
			if err != nil {
				b.Fatal(err)
			}
			warm, err := disk.Query(tc.query, nil)
			if err != nil {
				b.Fatal(err)
			}
			if !slices.Equal(warm.Columns, expected.Columns) || !reflect.DeepEqual(warm.Rows, expected.Rows) {
				b.Fatalf("disk answer differs: disk rows=%d expected rows=%d", len(warm.Rows), len(expected.Rows))
			}
			digest := graphBenchmarkDigest(expected)
			expectedRows := len(expected.Rows)
			b.ResetTimer()
			run := startGraphBenchmarkRun(b)
			matched := uint64(0)
			for range b.N {
				start := run.begin()
				got, err := disk.Query(tc.query, nil)
				run.end(start)
				if err == nil && len(got.Rows) == len(expected.Rows) && slices.Equal(got.Columns, expected.Columns) && reflect.DeepEqual(got.Rows, expected.Rows) {
					matched++
				}
			}
			run.report(b, b.Elapsed(), uint64(len(expected.Rows)), tc.edges)
			b.ReportMetric(float64(digest&((1<<53)-1)), "answer-digest-53")
			b.ReportMetric(float64(expectedRows), "expected-rows")
			b.ReportMetric(float64(matched)/float64(b.N), "answer-match-ratio")
			if matched != uint64(b.N) {
				b.Fatalf("answer match = %d/%d", matched, b.N)
			}
		})
	}
}

func BenchmarkGraphGoalStageCPU(b *testing.B) {
	db, path := graphGoalChain(b, 10_000)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db = graphGoalReopen(b, path, OpenOptions{WALCheckpointThresholdBytes: ^uint64(0)})
	cases := []struct {
		name string
		op   func() error
	}{
		{"read_node", func() error {
			return db.View(func(tx *Tx) error { _, err := tx.GetNode(5_000); return err })
		}},
		{"traversal_query", func() error {
			_, err := db.Query(graphGoalQuery, nil)
			return err
		}},
		{"decode_edge", func() error {
			return db.View(func(tx *Tx) error { _, err := tx.GetOutgoingEdges(5_000); return err })
		}},
		{"encode_write", func() error {
			return db.Update(func(tx *Tx) error { return tx.SetProperty(5_000, "stage", int64(1)) })
		}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			if err := tc.op(); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			run := startGraphBenchmarkRun(b)
			for range b.N {
				start := run.begin()
				err := tc.op()
				run.end(start)
				if err != nil {
					b.Fatal(err)
				}
			}
			run.report(b, b.Elapsed(), 0, 0)
		})
	}
}

func BenchmarkGraphGoalScale(b *testing.B) {
	type point struct {
		nodes   int
		nsPerOp float64
		peak    float64
	}
	var points []point
	for _, nodes := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("nodes_%d", nodes), func(b *testing.B) {
			db, path := graphGoalChain(b, nodes)
			middle := nodes / 2
			query := fmt.Sprintf(`MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) WHERE id(a) = %d RETURN id(c) AS id`, middle)
			if result, err := db.Query(query, nil); !graphGoalResultOK(result, 1, err) {
				b.Fatalf("warm rows=%d err=%v", len(result.Rows), err)
			}
			b.ResetTimer()
			run := startGraphBenchmarkRun(b)
			for range b.N {
				start := run.begin()
				result, err := db.Query(query, nil)
				run.end(start)
				if !graphGoalResultOK(result, 1, err) {
					b.Fatalf("rows=%d err=%v", len(result.Rows), err)
				}
			}
			nsPerOp, peak := graphBenchmarkReportRun(b, run, b.Elapsed(), 1, 2)
			graphGoalReportStorage(b, path, nodes, nodes-1)
			currentPoint := point{nodes: nodes, nsPerOp: nsPerOp, peak: peak}
			if len(points) != 0 && points[len(points)-1].nodes == nodes {
				points[len(points)-1] = currentPoint
			} else {
				points = append(points, currentPoint)
			}
			if len(points) > 1 && points[len(points)-2].nodes != nodes {
				previous := points[len(points)-2]
				b.ReportMetric((nsPerOp-previous.nsPerOp)/float64(nodes-previous.nodes), "latency-slope-ns/node-from-prev")
				b.ReportMetric((peak-previous.peak)/float64(nodes-previous.nodes), "heap-slope-B/node-from-prev")
			}
		})
	}
}
