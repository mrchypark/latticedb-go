# Graph decoding and deferred property materialization

Date: 2026-12-03. Platform: Apple M3, macOS arm64, Go 1.27.4.
Measurements use GOMAXPROCS=2 for all variants. This is a Go before/after
comparison, not a new Zig or Relate performance ranking.

## Changes

1. Point lookups and budgeted node/edge scans decode owned values directly from
   the borrowed bbolt value.
   The transaction lock protects decoding; visitors run after that lock is
   released. No borrowed string or slice can escape. FTS and stream record
   visitors retain their existing raw-copy path because their callbacks can
   perform further reads.
2. The page decoder builds native Properties directly, removing the persisted
   property tree and subsequent normalization copies. Byte-backed string
   decoding makes one owned string without a temporary byte buffer.
3. Simple anchored read-only directed paths with ID-only projections and
   ordering validate properties without constructing their values. This is
   projection-aware late materialization in a narrow part of the executor;
   existing row bindings still hold small node/edge records. This change does
   not replace the executor with packed ID columns. Property predicates,
   property/entity output, writes, labels, paths, optional/variable patterns,
   DISTINCT, WITH, UNION and pagination use full decoding.
   Eligibility is computed once after plan validation, before the immutable
   plan enters the query cache. Each execution checks its transaction/backend.

## Correctness and disk storage

The record format, writer, commit transaction, sync settings and recovery
protocol are unchanged. Both benchmark fixtures commit in batches of 1,000,
close the database, reopen it, warm queries and verify results before timing.
There are 10,000 nodes and 9,999 NEXT edges. The property fixture gives every
node a 64-byte body string. It uses the same six ID projection queries as the
empty-property chain.
The additional large-property fixture still has 10,000 nodes, but uses a 4KB
body and measures only anchored queries. It does not run a full traversal that
would exceed the unchanged default logical source budget.

CRC, ID/key agreement, UTF-8, duplicate keys, finite numbers, nesting depth,
element count and total property bytes remain checked. The topology-only mode
uses the same decoder allocation admission events as full decoding, including
the stored size and the conservative logical byte allowance for values it does
not allocate. MaxBytes therefore remains a logical safety limit, not an RSS
measurement. A large source cannot bypass admission by returning only an ID.

Regression coverage includes record ownership after reopen and transaction/DB
close, visitor reentry into the same transaction, wire-level empty collection
normalization, maximum map depth, malformed nested values with valid CRC,
matching full/topology admission, cumulative payload byte limits, duplicate
path results, property fallback and budget-pool reuse. Differential fuzzing
compares the retained legacy decoder, native decoder and topology validator.

## Phase 1 measurements

The baseline is d45ed5e plus the pending maintenance and earlier traversal
changes. For the property fixture, an overlay restores the four original store
files (`page_graph.go`, `page_read_budget.go`, `page_records.go`,
`binary_payload.go`) from d45ed5e while retaining the identical new benchmark
fixture. The phase-1 binary was captured before the ID-only mode was added.
Neither variant changes durability or cache settings.

The property runs alternate before, decoder, decoder, before. Each sample
averages five queries; the table uses the median of the two samples. Allocation
counts and bytes are cumulative per query, not peak memory.

| Query, property fixture | Before ms | Direct decoder ms | Before MB/op | Direct MB/op | Before allocations/op | Direct allocations/op |
|---|---:|---:|---:|---:|---:|---:|
| All 1-hop | 40.323 | 31.092 | 38.774 | 26.420 | 729,920 | 559,934 |
| All 2-hop | 84.274 | 65.571 | 72.377 | 53.462 | 1,471,376 | 1,201,411 |

These runs show about 23%/22% lower latency and 32%/26% fewer allocated bytes
for these two queries. The raw samples are [phase1-before.txt](phase1-before.txt)
and [phase1-decode.txt](phase1-decode.txt). Empty-property paired samples are
also retained. Their 1-hop timing spread is larger than the apparent gain;
allocation reductions are clearer than latency for that fixture. Earlier
unpaired runs under host load varied by more than an order of magnitude and
are not used to estimate speedup.

## Final candidate: matched CPU measurements

Later shared-host wall times varied substantially. The final comparison adds
`getrusage(RUSAGE_SELF)` user plus system CPU time around the query loop.
It includes runtime/GC CPU work during that loop and excludes fixture setup,
warmup and benchmark accounting. Descheduled time is not CPU time. CPU frequency,
memory pressure and caches can still vary, so raw sample ranges remain relevant.
`LATTICEDB_GRAPH_CPU=1` enables measurement only; the optimizations are selected
by code under normal execution and need no runtime tuning.

For the final full traversal, before/after binaries alternate A-B-B-A. Each run
has three one-query samples, for six samples per engine variant. These runs use
the final cached-plan candidate. The table reports median process CPU time,
not wall latency or a throughput estimate.

| 10K nodes, 64-byte body | Before CPU ms | Final CPU ms | CPU change | Before MB/op | Final MB/op | Allocation-byte change |
|---|---:|---:|---:|---:|---:|---:|
| All 1-hop | 161.603 | 123.847 | -23.4% | 38.773 | 26.420 | -31.9% |
| All 2-hop | 345.194 | 247.069 | -28.4% | 72.388 | 53.452 | -26.2% |

CPU ranges were 143.810–186.250 → 116.134–140.677 ms for 1-hop, and
315.249–377.633 → 240.933–273.865 ms for 2-hop. Allocations per query fell
729,919 → 559,937 and about 1,471,382 → 1,201,421. Raw samples:
[final-before.txt](final-before.txt), [final-after.txt](final-after.txt).

## ID-only ablation

The native control uses the same decoder implementation with full property
materialization, while an overlay disables the topology hint. The final candidate enables the
compiled eligibility flag. Neither control changes persistence or sync settings.
Runs alternate full-topology-topology-full; each sample averages 1,000 queries,
with three samples per run and six samples per variant. All paths below have an
ID anchor. These numbers measure the additional effect after direct decoding.

| Node body / query | Full-decode CPU µs | ID-only CPU µs | Full B/op | ID-only B/op |
|---|---:|---:|---:|---:|
| 64 B / 1-hop | 11.786 | 9.182 | 4584 | 4424 |
| 64 B / 2-hop | 19.151 | 15.206 | 7337 | 7097 |
| 4KB / 1-hop | 26.600 | 14.762 | 12907 | 4680 |
| 4KB / 2-hop | 35.617 | 22.793 | 19837 | 7497 |
| 4KB / ordered 1-hop | 20.737 | 14.579 | 13098 | 4872 |
| 4KB / ordered 2-hop | 33.561 | 24.300 | 20028 | 7689 |

The 4KB 2-hop case saves about 36% CPU and 62% allocated bytes beyond the
direct decoder. Small-property ordered queries show a smaller benefit; not
every case establishes a latency gain. Raw samples and their ranges are in
[id-full-decode.txt](id-full-decode.txt) and [id-topology.txt](id-topology.txt).
Earlier eligibility checks walked the plan on every execution. That version
showed noisy small-record CPU results; the final immutable plan flag removes
that repeated work.

A separate CPU check for the existing node-lookup workload also retains lower
allocation counts (37 → 25). [lookup-before.txt](lookup-before.txt) and
[lookup-after.txt](lookup-after.txt) retain its CPU/wall samples; this extra
workload uses the existing 1K-node read fixture, not the 10K graph fixture.

## Verification

- [Final `go test ./...`](test-all.txt), [conformance](test-conformance.txt),
  conformance [race](test-conformance-race.txt), and `go vet ./...` passed.
- The first `go test -race ./...` exceeded the default ten-minute engine package
  timeout during the unchanged in-memory `TestVectorIndexRecallAndDeletion`.
  All other packages passed. The engine retry with `-timeout=30m` [passed](test-engine-race.txt).
- After the last plan-flag change, the full normal suite and the affected
  query/source/cache/grammar/traversal [race suite](test-query-race.txt) passed.
  The grammar matrix and runtime conformance were checked before updating the
  audited parser digest for the new derived-plan assignment; syntax is unchanged.
- [Differential fuzzing](fuzz.txt) and the graph comparison parser's
  [four tests](test-graph-parser.txt), including optional CPU metrics, passed.
- Independent code reviews checked borrowing/leases, full validation and the
  immutable plan flag. No actionable finding remained after integration.

[provenance.json](provenance.json), [source-sha256.txt](source-sha256.txt) and
[build.txt](build.txt) identify the uncommitted candidate and local binaries.
The baseline overlay restores the four store files listed above from the base
commit; the native control replaces `PageReadTopologyOnly`,
`idOnlyTraversalEligible` and `idOnlyTraversalShape` with false-returning methods.
The baseline benchmark fixture and query strings otherwise remain the same.

## Reproduction

Build a test binary once per candidate so compilation does not overlap timing:

```
go test -c -o /tmp/graph-candidate.test .
GOMAXPROCS=2 /tmp/graph-candidate.test -test.run '^$' \
  -test.bench '^BenchmarkGraphTraversal(Disk|PropertiesDisk)$/^(one_hop|two_hop)$' \
  -test.benchtime=5x -test.count=3
GOMAXPROCS=2 /tmp/graph-candidate.test -test.run '^$' \
  -test.bench '^BenchmarkGraphTraversal(Disk|PropertiesDisk)$/^anchored_' \
  -test.benchtime=3000x -test.count=3
LATTICEDB_GRAPH_CPU=1 GOMAXPROCS=2 /tmp/graph-candidate.test -test.run '^$' \
  -test.bench '^BenchmarkGraphTraversalPropertiesDisk$/^(one_hop|two_hop)$' \
  -test.benchtime=1x -test.count=3
LATTICEDB_GRAPH_CPU=1 GOMAXPROCS=2 /tmp/graph-candidate.test -test.run '^$' \
  -test.bench '^BenchmarkGraphTraversal(PropertiesDisk|LargePropertiesDisk)$/^anchored_' \
  -test.benchtime=1000x -test.count=3
```

Use alternating runs on the same host. The current measurements do not cover
cold-cache access, high fan-out, concurrent clients or a graph larger than RAM.
They establish neither a language limit nor peak RSS savings. No 100K run or
custom storage-engine rewrite is part of this change. The [Relate reference](../../maintenance/relate-reference-2026-12-03.md)
records relevant execution ideas and the different memory-resident storage model.
