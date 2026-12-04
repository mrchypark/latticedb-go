# Graph performance refactoring assessment

Date: 2026-12-03. Scope: Go graph traversal first; disk persistence and correctness remain requirements. This is a ranked design assessment, not a claim that the proposed changes have improved performance.

Implementation follow-up: direct owned decoding and a narrow ID-only anchored traversal mode are implemented and measured in the [10K-node report](../benchmarks/graph-decode-2026-12-03/README.md). The broader executor and write-path ideas below remain proposals. The [Relate reference](relate-reference-2026-12-03.md) adds a source-backed comparison of topology/property separation and storage boundaries.

## Benchmark reference

New benchmark runs use the immutable reference in [zig-reference.json](../../scripts/zig-reference.json): [LatticeDB v0.19.0](https://github.com/jeffhajewski/latticedb/releases/tag/v0.19.0), commit `474aa800264bc73d5b116369807ec53a9db23574`, Zig 0.16.0, ReleaseFast. Both adapters require database format 5 and big-endian ID keys at creation and after reopening. CI verifies the tag SHA and package/compiler declarations before building. The manifest and graph adapter hash accompany benchmark artifacts.

The [existing graph measurements](../benchmarks/graph-traversal-2026-12-03/README.md) used v0.18.1. They remain historical evidence; changing the reference does not turn them into v0.19.0 results. A chain alone does not represent high fan-out, skewed graphs, concurrency, or cold storage.

The [v0.19.0 adapter validation](../benchmarks/zig-reference-v0190-2026-12-03/README.md) passed all six 10K-node graph cases. It is not a paired Go/Zig performance comparison.

## Evidence and priority

The current ID-seek optimization removes unrelated scans. The next opportunity is reducing the cost of each visited record. The earlier CPU/allocation profiles include fixture construction and runtime work; they identify paths to investigate, but cannot establish query-only CPU percentages. The current implementation already uses big-endian page keys. `Tx.Scan` uses one cursor throughout each scan, but creates a cursor on each invocation. The separate `ReadPairBounded` path has a reusable cursor; that does not establish reuse across graph posting scans.

| Order | Change | Evidence | Main risk |
|---|---|---|---|
| 1 | Decode owned records directly from borrowed page values | `visitReadRecord` clones raw bytes before decoding; property decoding creates intermediate representations | Escaping mmap-backed data, callback lock reentry, resource accounting |
| 2 | Keep IDs during traversal; materialize properties when needed | `applyAdjacentEdge` and row slots carry decoded records even for ID projections | Validation, resource limits, output order and query semantics |
| 3 | Execute simple paths in bounded batches of typed slots | `queryRow.clone` clones slots for expansion | Duplicate multiplicity, nulls, cancellation, retaining large batches |
| 4 | Use bounded query-local record reuse | `ownSource` tracks individual leases and repeated reads | Retaining dead records, stale writable state |
| 5 | Sort large edge writes by physical bucket | `PutEdge` interleaves record and index bucket writes | Extra staging memory and changing transaction visibility |

The first change is the smallest useful experiment. The second is the largest structural opportunity for graph reads. Steps 3 and 4 need independent measurements after those changes. Step 5 addresses bulk writes, not traversal latency.

## 1. Remove intermediate copies and decode representations

Start with read-only node/edge point reads. `internal/pagestore/get_bounded.go` already provides `ReadBounded`. It holds the transaction mutex during the callback. Decode and validate a fully owned record inside that callback, then invoke the record visitor after the lock is released. Do not wrap the existing generic visitor: visitors can perform nested reads and deadlock. Exclude FTS/tokenization from the first prototype.

Reserve the stored logical byte count before decoding, even when the raw bytes no longer need a physical clone. Preserve record-size limits, CRC, ID/key agreement, UTF-8, duplicate-key and nesting checks. Owned strings, arrays and maps must remain valid after transaction close. Do not let unsafe strings or slices reference mmap pages after the callback.

As a separate step, decode directly into the native record/property representation instead of creating persisted maps and then normalizing them. The existing decoder remains a differential test oracle during development. Remove conservative accounting for eliminated representations only after the new allocation path is verified; do not simply lower the budget multiplier.

Acceptance: corruption and resource-limit tests retain their behavior; fuzz/differential decoding agrees; records survive transaction close; focused race tests pass. Require a visitor that reads through the same `*pagestore.Tx` after `ReadBounded` returns, to expose accidental lock-held visitor invocation. Compare query-only CPU profiles, B/op and allocs/op before and after on the same fixture. Reject a lower-allocation implementation if repeated latency measurements show a meaningful regression.

## 2. Separate topology traversal from property materialization

Represent intermediate bindings as entity kind and ID. Load properties or complete entities at the expression/output boundary. Initially support only simple read-only fixed-hop directed paths, with the existing executor as fallback. Keep result order and duplicate multiplicity.

This is not permission to skip record validation. `TestQueryDiskSourcesAdmittedBeforeDecode` intentionally rejects a query over a large source property when its source exceeds MaxBytes, even if the result contains only an ID. Preserve that contract by admitting the logical source size and validating unmaterialized values, or propose an explicit contract change separately. Key existence alone is insufficient evidence of a valid record.

Current outgoing keys contain source ID and edge ID, so they still require an edge lookup for target/type. Consider a covering topology index only after the ID-first prototype proves these lookups dominate. Any new index needs atomic maintenance, corruption checks, and recovery tests. The existing `edge-order` index is ordered for export; it is not automatically a replacement for typed adjacency. Avoid a storage-format change in the first experiment.

Acceptance: differential results for ordered/unordered paths, reversed edges, self-loops, duplicate paths, missing records and parameter failures. Require decode-equivalent rejection of malformed nested property values, duplicate property keys and invalid UTF-8. Keep cancellation and decoder allocation admission checks before allocation. Verify fallback behavior for WITH, EXISTS, aggregation, DISTINCT, OPTIONAL MATCH, variable paths and writes. Test live result ownership after transaction close.

## 3. Bound execution and ownership

After ID-first traversal, compare typed ID batches of 64, 256 and 1,024 entries. Keep validity bits and stable sequence positions. Materialize existing rows at unsupported boundaries. Charge batch capacity before allocation; release dead batches promptly. Batch size is an experimental variable, not a fixed performance promise.

A query-local cache may reuse immutable records by `(kind, ID)` within one read snapshot. Bound it by bytes and account for pinned live sources. An arena that retains every record until query end can increase peak memory and make previously streaming queries fail. Do not replace lease/root tracking until tests establish equivalent lifetime and limit behavior. Add MaxBytes threshold tests for repeated endpoint/path references and retained output rows; sharing allocation identity changes the current per-allocation accounting and must not silently weaken admission. Exclude writable transactions until invalidation is designed and verified.

Use ordinary Go typed buffers and clear ownership. Experimental arenas, unsafe mmap-backed strings, global object pools and GC environment changes are not prerequisites.

## 4. Evaluate bucket-sorted writes independently

Go already sorts primary edge IDs before commit. `PageGraph.PutEdge` still alternates record, outgoing, incoming, type and canonical-order buckets. A candidate implementation could stage compact descriptors and sort within each physical bucket, inside the same bbolt transaction and logical savepoint.

Do not reorder across OrderedUpdate item boundaries or change prefix visibility, before-images, index cleanup, endpoint validation, history or rollback. Admit staging memory first. Retain synchronous durable commit. Zig v0.19.0's sorted-apply gains motivate the experiment, but do not predict Go gains: bbolt has a different page-spill and atomic-commit model. Do not copy Zig's threshold without Go measurements.

Compare batches of 1K, 10K and 100K edges on uniform and hub-heavy graphs. Record commit latency distributions, bytes written, file growth, bbolt statistics, and peak staging memory. Verify reopen and interrupted-write recovery. Stop if sorting costs exceed the avoided page work.

## Measurement and decision gates

1. Capture an unchanged baseline with separate fixture creation and query-only profiling. Record Go/Zig revisions, compiler versions, hardware, cache settings and durability settings.
2. Measure 10K-node chain, high fan-out and skewed fixtures. Include full scans, ID anchors, one/two-hop paths, ordered results, scalar ID output and property output. Alternate before/after runs and retain raw samples.
3. Report latency ranges, allocated bytes, allocation count, peak RSS, and CPU time separately. Separate Go heap from resident file mappings where platform counters allow it. RSS alone does not establish heap usage.
4. Run behavioral, corruption, resource-limit, cancellation, concurrency and reopen tests proportional to each change. A fast result with weaker validation or persistence is a rejection.
5. Test 100K after a 10K candidate shows a repeatable benefit without unacceptable memory growth. Compare the same logical graph and query contract against the pinned Zig reference.

Do not replace bbolt or design a custom page store unless the narrower changes leave a measured, material storage bottleneck. No language limitation or promised speed multiplier is established by the current evidence.

Two independent local code reviews informed this assessment. Optional Pro consultation was not submitted because its shared composer contained an unrelated unsent draft; that draft was preserved. The recommendations above remain hypotheses to verify against code and controlled measurements.
