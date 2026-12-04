# Graph performance goal measurements

Final comparison of `feature/graph-performance-goals` against `origin/main` at
`a6b156255f28022985e5bf9458b88eea43815da2` (`v0.16.1`). Measurements use the
real on-disk page store, reopen the database for cold and read measurements, and
run with `GOMAXPROCS=2`.

The machine was an Apple M3 running Darwin/arm64 with Go 1.27.4. The host was
shared during collection. Load average varied from roughly 9 to 23, and several
wall-clock runs contain multi-second scheduler pauses. Allocation, CPU, database
integrity, durable commit ordering, and repeated medians are the primary
evidence. Single wall-clock outliers are reported as host noise where relevant.

## Implemented changes

The candidate now:

- reuses traversal scopes, root tracking objects, page cursors, and fixed uint64
  key buffers;
- stores CRC-protected edge-type tags in adjacency postings so typed traversals
  reject non-matching edge records before decoding their payloads, and checks
  the exact edge-type index before a mismatched tag can suppress a record. The
  parser computes the allocation-free relation-type checksum once for each
  immutable relationship pattern;
- removes the redundant `edge-order` index. Canonical ordering uses a
  bounded compact-key sorter, reloads one full edge at a time for output, sizes
  each sort batch to a `4 MiB` aggregate key ceiling using the largest observed
  type width, and compares the primary-record scan with the pinned edge count
  before publishing any destination. Catalog records use a new marker so older
  binaries reject a file they cannot export completely, while this version still
  reads legacy catalogs;
- skips an index-maintenance write transaction when a writable page database is
  already current, its manual/declared FTS indexes are ready, and no stale
  configured-property index remains; all open-time probes share the same budget;
- keeps extra virtual mapping headroom on 64-bit Unix and falls back to bbolt's
  base mapping request when address-space limits reject the reserve; mapping
  headroom is decoupled from file preallocation so later commits still honor
  file-size limits;
- hands freshly built changefeed payloads to the stream store without cloning
  them again;
- retains bbolt's data-page flush before meta publication and its post-meta
  flush, preserving crash atomicity when a power cut interrupts an in-flight
  commit;
- removes the duplicate checkpoint file sync.

The candidate keeps record CRC, size, ID, label, edge-type, and UTF-8 validation;
byte ownership after transaction close; snapshot isolation; cancellation;
resource admission; `MaxBytes`/`MaxWork`/`MaxRows`; synchronous durability; and
crash/reopen behavior.

## Query latency and throughput

The traversal benchmark reads all matching rows. Wall P50 and CPU are medians of
three clean 20-iteration runs. CPU is process CPU consumed per operation.

| Workload | Metric | Baseline | Candidate | Change |
|---|---:|---:|---:|---:|
| 10K chain, one hop | wall P50 | 42.282 ms | 31.505 ms | -25.5% |
| 10K chain, one hop | CPU/op | 53.670 ms | 39.560 ms | -26.3% |
| 10K chain, one hop | `B/op` | 23.78 MB | 16.90 MB | -28.9% |
| 10K chain, one hop | `allocs/op` | 479,933 | 279,951 | -41.7% |
| 10K chain, two hops | wall P50 | 99.704 ms | 80.930 ms | -18.8% |
| 10K chain, two hops | CPU/op | 149.331 ms | 108.391 ms | -27.4% |
| 10K chain, two hops | `B/op` | 49.66 MB | 34.07 MB | -31.4% |
| 10K chain, two hops | `allocs/op` | 1,049,963 | 610,019 | -41.9% |
| anchored one hop | P50 | 6.250 µs | 5.250 µs | -16.0% |
| anchored one hop | CPU/op | 14.35 µs | 11.85 µs | -17.4% |
| anchored one hop | allocation | 4,712 B / 94.75 | 3,836 B / 72.60 | -18.6% / -23.4% |
| anchored two hops | P50 | 9.958 µs | 7.958 µs | -20.1% |
| anchored two hops | CPU/op | 22.20 µs | 14.50 µs | -34.7% |
| anchored two hops | allocation | 7,332 B / 152.6 | 5,596 B / 106.0 | -23.8% / -30.5% |

The repeated full one-hop run used `1.249` cores on the candidate and `1.280` on
the baseline with `GOMAXPROCS=2`, or `62.5%` and `64.0%` of the two-core budget.
The two-hop rows used `1.245` and `1.280` cores, or `62.3%` and `64.0%`.

Median maximum latency also improved: one hop `44.409 ms → 34.340 ms`, two hops
`163.934 ms → 152.901 ms`, anchored one hop `42.708 µs → 39.667 µs`, and
anchored two hops `49.375 µs → 39.375 µs`.

Typed fanout uses 4,096 outgoing edges split evenly between `HOT` and `COLD`.

| Case | Metric | Baseline | Candidate |
|---|---:|---:|---:|
| `HOT` only | P50 | 11.511 ms | 9.274 ms |
| `HOT` only | CPU/op | 14.251 ms | 11.039 ms |
| `HOT` only | allocation | 6.30 MB / 139,267 | 3.52 MB / 59,393 |
| `HOT` only | edge decode / result | 2.000 | 1.000 |
| all types | CPU/op | 27.880 ms | 19.866 ms |
| all types | allocation | 10.16 MB / 204,715 | 7.15 MB / 118,699 |

The unnecessary edge-decode ratio fell from `0.500` to `0`. The typed scan skips
the record entirely when its adjacency tag does not match. A regression test
corrupts a non-matching edge record; the typed query succeeds, while the
all-types query detects the corruption.

## Concurrency and mixed workloads

The concurrency values below are midpoints of two clean 5,000-operation runs per
client count.

| Clients | P50 / P95 | QPS | alloc objects/op |
|---:|---:|---:|---:|
| 1 baseline | 15.96 µs / 43.06 µs | 46,751 | 173.0 |
| 1 candidate | 11.52 µs / 26.48 µs | 67,134 | 122.0 |
| 8 baseline | 80.13 µs / 639.96 µs | 44,460 | 173.0 |
| 8 candidate | 83.48 µs / 416.40 µs | 58,997 | 122.0 |
| 32 baseline | 129.71 µs / 3.149 ms | 44,577 | 173.1 |
| 32 candidate | 197.13 µs / 1.619 ms | 77,311 | 122.1 |

Tail latency and throughput improved at 8 and 32 clients. P50 was worse for those
two rows in these runs; the host load makes sub-millisecond medians noisy. The
1.000 on-time ratio held for every candidate row.

The mixed workload uses eight concurrent readers and one serialized writer in a
90:10 read/write ratio.

| Metric | Baseline | Candidate |
|---|---:|---:|
| total ops/s | 817.8 | 1,449 |
| read ops/s | 736.0 | 1,304 |
| write ops/s | 81.78 | 144.9 |
| P50 / P95 | 31.21 µs / 55.10 ms | 35.25 µs / 30.82 ms |
| CPU/op | 188.1 µs | 120.4 µs |
| `B/op` | 22,624 | 20,943 |
| `allocs/op` | 197.9 | 150.1 |

The candidate completed all 1,000 writes while read snapshots remained open.
The larger Unix mapping headroom prevents the conservative snapshot-growth
reservation from rejecting bounded writes at a power-of-two mapping boundary.

## Durable commits and checkpoints

Full-durability single-property commits use `DurabilityFull` and an effectively
disabled automatic checkpoint threshold.

| Metric | Baseline | Candidate |
|---|---:|---:|
| P50 | 7.036 ms | 6.034 ms |
| P95 | 8.996 ms | 7.041 ms |
| P99 | 9.022 ms | 7.064 ms |
| sync commits/s | 138.9 | 158.3 |
| CPU/op | 713.6 µs | 478.6 µs |
| `B/op` | 105,620 | 105,726 |
| `allocs/op` | 390.2 | 383.2 |

An experiment that replaced bbolt's two ordered flush points with one final
flush was removed. It admitted a crash image in which the new meta page was
durable while one referenced data page was not. The retained implementation
uses bbolt's data-before-meta and post-meta synchronization.

Checkpoint work now costs `584 ns` P50 and `1.166 µs` maximum, versus `3.019 µs`
P50 and `3.037 ms` maximum on the baseline. The repeated sync was removed from
`checkpointPages`; every durable page commit already ends in a synchronous flush.

## Cold open and recovery

| Workload | Metric | Baseline | Candidate |
|---|---:|---:|---:|
| 10K cold open | P50 / P95 | 8.831 ms / 13.160 ms | 0.277 ms / 0.334 ms |
| 10K cold open | CPU/op | 1.736 ms | 0.310 ms |
| 10K cold open | allocation | 104,636 B / 327.3 | 37,400 B / 223.2 |
| committed-WAL recovery | P50 / P95 | 18.127 ms / 40.008 ms | 0.359 ms / 0.489 ms |
| committed-WAL recovery | CPU/op | 4.495 ms | 2.370 ms |
| committed-WAL recovery | allocation | 1.184 MB / 548.2 | 1.115 MB / 425.7 |

The cold-open path avoids a write transaction and commit when the search-history
stamp is current and no stale configured-property FTS index needs removal. A
low-budget reopen still invalidates stale configured indexes and remains covered
by its regression test.

## Scale, CPU stages, and memory

Each scale row is the median of five 20-iteration runs.

| Nodes | P50 baseline | P50 candidate | CPU/op baseline | CPU/op candidate |
|---:|---:|---:|---:|---:|
| 1K | 10.500 µs | 8.584 µs | 15.70 µs | 13.75 µs |
| 10K | 10.458 µs | 8.792 µs | 15.55 µs | 14.150 µs |
| 100K | 10.791 µs | 8.916 µs | 14.950 µs | 13.800 µs |

Between 10K and 100K nodes, the latency slope fell from `0.0037 ns/node` to
`0.0014 ns/node`. The peak-sampled heap slope fell from `1.38 B/node` to
`1.34 B/node`.

| 100K metric | Baseline | Candidate |
|---|---:|---:|
| query `B/op` | 7,373 | 5,621 |
| query `allocs/op` | 170.7 | 122.8 |
| peak sampled heap | 2.365 MB | 2.239 MB |
| process peak RSS | 95.75 MB | 94.60 MB |
| anonymous resident | 36.10 MB | 32.95 MB |
| file-mapped resident | 188,416 B | 172,032 B |

The 100K query stages improved as follows: node read CPU `12.70 µs → 12.05 µs`,
traversal query CPU `40.50 µs → 28.30 µs`, edge decode CPU `17.50 µs → 17.20 µs`,
and write encode plus commit CPU `1.269 ms → 0.763 ms`.

For the allocation-heavy two-hop traversal, GCs/op fell from `11.8` to `8.15`.
The mixed workload's GC pause fell from `7.727 µs/op` to `2.918 µs/op`. The 100K
single-query measured runs recorded no GC.

## Database file size

After 100K nodes and 99,999 edges:

| File measurement | Baseline | Candidate | Change |
|---|---:|---:|---:|
| committed working file | 84,754,662 B | 73,056,485 B | -13.8% |
| compacted file | 38,125,798 B | 37,568,741 B | -1.46% |
| compacted bytes/node | 381.3 B | 375.7 B | -1.47% |
| compacted bytes/edge | 381.3 B | 375.7 B | -1.47% |

The working file no longer pre-extends in large allocator chunks. The candidate's
exact committed file is smaller in this workload. `Compact` still reduces the
logical tree further in both versions.

## Correctness, limits, and answers

- `limit-compliance-ratio` is `1.000` for `MaxRows`, `MaxBytes`, and `MaxWork`.
- `answer-match-ratio` is `1.000` for one-hop, two-hop, and
  anchored-property queries against the resident engine.
- Digest and cardinality match exactly. The two-hop digest is
  `2223367965494796` with 9,998 rows in both variants.
- Corrupt adjacency type tags are rejected. Legacy empty postings remain
  readable. A valid tag copied from another posting cannot suppress a matching
  edge. Typed results survive reopen and edge-type mutation.
- Canonical export rejects a missing primary edge record, malformed index keys,
  and a posting count that differs from the edge count. A rejected page-backed
  dump does not replace an existing destination. Page-backed and resident graphs
  use the same documented source/target/type/id edge order. The sorting heap
  retains compact keys rather than decoded property payloads; the regression
  fixture's first-edge retained heap increase was 1,178,464 bytes for 96 edges
  carrying 256 KiB properties each. A second fixture with 512 distinct
  30,000-byte type names retained 4,480,432 bytes at the first edge.
- The allocation regression checks a 30,000-byte relation type. The new string
  checksum has zero allocations, and parsed patterns cache it for every endpoint
  expansion.
- Typed fixed-hop and variable-length traversal charge every inspected posting
  to `MaxWork` in page, overlay, and resident storage.
- A writable reopen rebuilds every missing manual or declared FTS index before
  taking the no-maintenance path; readiness checks use bounded value reads.
- A v0.16.1 binary rejects databases written by this candidate. This candidate
  reads and exports an untouched v0.16.1 database.
- `go test -count=1 ./...`, `go vet ./...`, and the final `-race` runs pass.

## Verification

Final commands:

```sh
go test -count=1 ./...
go vet ./...
go test -race -count=1 ./internal/pagestore ./internal/store ./internal/exporter
go test -race -count=1 ./internal/engine -run \
  'Test(PageSnapshotGrowthBackpressureReleasesWriter|PageCommit|FTSNamespaceInvalidationUsesOpenBudget|StaleFTSCleanupAndPreparationShareOpenBudget|PageGraph|.*Crash.*|.*Recovery.*)'
GOOS=js GOARCH=wasm go test -c -o /tmp/latticedb-js.test
GOOS=wasip1 GOARCH=wasm go test -c -o /tmp/latticedb-wasi.test
GOOS=plan9 GOARCH=amd64 go test -c -o /tmp/latticedb-plan9.test
GOOS=js GOARCH=wasm go test -c ./internal/pagestore
GOOS=wasip1 GOARCH=wasm go test -c ./internal/pagestore
GOOS=plan9 GOARCH=amd64 go test -c ./internal/pagestore
git diff --check
```

All final commands passed.

## Evidence and reproduction

Final raw logs are stored beside this report:

- `final-{candidate,baseline}-cold-recovery.txt`
- `final-{candidate,baseline}-commit-durable.txt`
- `final-candidate-{commit-durable,typed-fanout}-repeat.txt`
- `final-{candidate,baseline}-checkpoint.txt`
- `final-{candidate,baseline}-mixed.txt`
- `final-{candidate,baseline}-concurrency.txt`
- `final-{candidate,baseline}-disk-footprint.txt`
- `final-{candidate,baseline}-correctness-performance.txt`
- `final-{candidate,baseline}-traversal-repeat.txt`
- `final-{candidate,baseline}-stage-cpu.txt`
- `final-{candidate,baseline}-scale-100k.txt`
- `final-{candidate,baseline}-scale-small.txt`

The original long-form paired logs remain in this directory as historical
evidence. Reproduce a benchmark with:

```sh
LATTICEDB_GRAPH_METRICS=1 GOMAXPROCS=2 go test -run '^$' \
  -bench '^BenchmarkGraphGoalColdOpen$' -benchtime=20x -count=1
```

`on-time-ratio` uses a one-second deadline. RSS is the process high-water mark;
file and anonymous resident memory come from macOS `vmmap -summary` or Linux
`smaps_rollup`.
