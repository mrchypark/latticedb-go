# Graph-first disk benchmark (2026-12-03)

The workload is a chain of 10,000 nodes and 9,999 NEXT edges through public
persistent database APIs. Both fixtures use 1,000-node commit batches, close,
reopen, warm each query, and check exact result cardinality and the complete
expected ID range with no duplicate IDs. Timed queries include result
materialization; fixture creation and validation are excluded. This is not a
cold-cache, fan-out, concurrent-client, or end-to-end transaction comparison.

The Go candidate starts at d45ed5e plus the pending maintenance refactoring and
this graph optimization. The before binary contains the same maintenance
changes without the graph optimization. Both use Go 1.27.4 on Apple M3 macOS
arm64 with GOMAXPROCS=2. Zig uses LatticeDB v0.18.1, commit
ce4d672ed3996931f2bd00c36238203502a7360c, Zig 0.16.0, ReleaseFast and smp_allocator.
The two engines generate equivalent chains, not identical storage files.
Go and Zig retain their default database caches; process memory is not capped.

## Changes

1. Read-only adjacent expansion reuses a matching immutable endpoint already
owned by the live input row. Writable transactions resolve the current overlay.
Cancellation checks, output ownership and reversed/self-loop handling remain.
2. Simple directed paths with one literal/parameter ID equality on the first
source use its outgoing edge IDs, sorted into the original global edge order.
Record validation and the final WHERE filter still run. No whole-path reorder
or synthetic binding is introduced. Candidate slice growth is admitted before
allocation; its reservation is released on helper return before the existing
ID application acquires it, matching property-index candidate ownership.
3. For the same eligible directed ID seek, ordered planning avoids cardinality
scans that would only rediscover the same start. Final ORDER BY remains active.
Complex predicates, pattern properties/labels, optional/variable/undirected
patterns, inherited inputs, chained query parts and writable transactions keep
the original path. Resource work now follows the accessed adjacency, not all
unrelated edges; a query can succeed with a lower MaxWork after optimization.

The graph comparison is added before the long vector measurements in CI, with
raw graph output and graph-report.md included in the existing performance
artifact. The comparison parser rejects missing samples, duplicate Zig samples,
and wrong cardinalities. This workflow change has been checked locally but has
not yet been executed remotely.

## Profiling and interpretation

before.cpu and before.mem were captured locally for 50 anchored two-hop
iterations. Go's standard profile includes fixture/runtime work, so sample
shares are not query-only wall-time shares. Repeated page node reads, binary
record decoding, source bookkeeping and bbolt cursor search are allocation
hotspots. The change reduces reads rather than changing GC or disk durability.
Profiles and executable binaries are temporary local diagnostics, not committed.

The initial all-path before/after timings varied substantially with other host
activity. Alternating before/after binaries in the order before, after, after,
before gave the raw paired-*.txt files. Endpoint reuse alone reduced 2-hop
allocations from about 1.31M to 1.17M and allocated bytes from 58.52 MB to about
53.07 MB. These are cumulative allocations per query, not peak RSS.

## Reproduction

```
GOMAXPROCS=2 go test -run '^$' -bench '^BenchmarkGraphTraversalDisk$' -benchtime=10x -count=3 .
```

From the pinned Zig source root:

```
/path/to/zig-0.16.0 build-exe -O ReleaseFast -lc --dep lattice --dep compat \
  -Mroot=/path/to/latticedb-go/scripts/graph-traversal-zig.zig \
  --dep compat --dep lattice -Mlattice=src/main.zig -Mcompat=src/compat.zig \
  -femit-bin=/tmp/latticedb-graph-zig
/tmp/latticedb-graph-zig /path/to/nonexistent/smoke.db --smoke
/tmp/latticedb-graph-zig /path/to/nonexistent/graph.db
```

Go's per-sample time averages benchmark iterations. Zig times individual queries
and excludes explicit result deallocation from the interval; Go GC may run
inside it. Compare ratios only within these limitations. No language-wide speed,
CPU-utilization, RSS, or cold-storage superiority is established.


## Final Go before/after medians

| Query | Before ms | After ms | Before B/op | After B/op | Before allocs/op | After allocs/op |
|---|---:|---:|---:|---:|---:|---:|
| one_hop | 196.867 | 80.722 | 25818290 | 25818326 | 549923 | 549923 |
| two_hop | 217.542 | 132.161 | 58519688 | 53078860 | 1309922 | 1169944 |
| anchored_one_hop | 81.388 | 0.008 | 22550701 | 4520 | 530166 | 101 |
| anchored_two_hop | 206.114 | 0.014 | 55252298 | 7288 | 1290167 | 164 |
| anchored_one_hop_ordered | 1.268 | 0.008 | 168466 | 4712 | 10188 | 108 |
| anchored_two_hop_ordered | 1.698 | 0.012 | 333544 | 7480 | 20298 | 171 |

Before uses three samples of three iterations; final Go uses three samples of ten iterations. The input, queries and settings are unchanged. Large ID-seek improvements follow elimination of unrelated source reads. The general before/after wall-time percentages remain noisy.

See [comparison.md](comparison.md) for the freshly measured Zig comparison. A second complete Zig run is retained as zig-repeat.txt: across these two runs, one-hop timings range from 21.6 to 148.6 ms, two-hop from 32.3 to 214.1 ms, and ID-anchored two-hop from 3.0 to 248.1 microseconds. This spread prevents a reliable claim that Go is faster in any case merely because a median ratio is below one. It also prevents treating this host as a stable release performance baseline.

## Validation

- Full `go test ./...` passed after the product changes.
- Query/source/ordered focused race suites passed before the final explicit
  posting-work charge; the final source/endpoint/direction suite was run again.
- Final `TestDirectedTraversalSeed` race tests passed, including exact ordered
  rows at MaxWork 64, rejection of the writable full-scan fallback at that same
  budget, and early termination of a 128-edge fanout collector at MaxWork 1.
- `go vet`, conformance tests, `actionlint`, Python graph-report tests, and
  `git diff --check` passed.
- Zig smoke and all six 10K public queries passed full expected-ID checks with
  the final ReleaseFast adapter. Compilation uses the pinned 0.16.0 compiler.

No storage mutation or durability policy changed. No actual filesystem sync
failure was injected. Peak RSS and CPU utilization were not measured. Pro
consultation was not submitted because the shared project composer contained
an unrelated unsent draft; independent local code review was completed instead.

The final combined source/endpoint/direction/seed race suite also passed after
all test changes: `go test -race ./internal/engine -run
'TestDirectedTraversal|TestTraversalEndpoint|TestPageTraversal|Test.*Source'
-count=1`. Comparison tables include sample ranges to expose host noise.
