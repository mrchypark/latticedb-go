# Relate design reference

Date: 2026-12-03. This is a design reference for LatticeDB Go, not a benchmark comparison or a plan to adopt Relate's storage engine.

## Inspected upstream revision

Repository: [relatedb/relate](https://github.com/relatedb/relate)

Inspected commit: [`12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5`](https://github.com/relatedb/relate/tree/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5), cloned from the public repository on 2026-12-03. All source links below are fixed to that commit.

## What Relate is doing

Relate explicitly describes its engine as an in-memory property graph. Its durable forms are a write-ahead log (WAL) plus checkpoint snapshots; the default snapshot uses Parquet shards. See the [README](https://github.com/relatedb/relate/blob/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5/README.md#L9-L23) and [storage-format reference](https://github.com/relatedb/relate/blob/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5/docs/reference/storage-formats.md#L1-L20).

The topology working set is separate from property-oriented checkpoint layout. The adjacency design uses a per-`(node, relationship type, direction)` in-memory chunk with a committed delta, immutable sealed region, and transaction overlay. Reads merge delta and sealed topology; checkpoint compaction folds the delta into the sealed representation. [ADR-0551](https://github.com/relatedb/relate/blob/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5/docs/adr/0551-sealed-delta-adjacency-store.md#L40-L70) specifies the tiers, ordering, tombstones, and compaction trigger. Its durable checkpoint does not serialize that derived sealed-plus-delta layout; open/replay rebuilds the in-memory adjacency structure. [The same ADR](https://github.com/relatedb/relate/blob/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5/docs/adr/0551-sealed-delta-adjacency-store.md#L132-L140) makes this boundary explicit.

Its property-store research proposes node-ID/row-position carrying execution: topology supplies candidate IDs, and properties are decoded only for property predicates or projection. The source labels this as a design/measurement direction, including scalar property reads and late materialization; it is not evidence about LatticeDB Go throughput. See [the operator matrix](https://github.com/relatedb/relate/blob/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5/workload-mapping-findings.md#L10-L29). The default durable Parquet encoding is wide-column checkpoint data, which is a separate snapshot-format choice rather than an adjacency traversal API. [ADR-0553](https://github.com/relatedb/relate/blob/12ec2bb72ef9cd8239ee7bebc3c28f89f3af2dd5/docs/adr/0553-wide-columns-are-the-parquet-checkpoint-format.md#L20-L58) records that decision.

## Relevance to the current Go refactor

The useful shared principle is narrow: **keep topology navigation and property materialization separate when query semantics allow it**. It supports two staged LatticeDB Go experiments:

1. Remove the unnecessary raw-value copy and intermediate decoded representation while preserving one fully owned, validated `NodeRecord` or `EdgeRecord` before the visitor runs. This is the immediate work. It changes neither LatticeDB Go's bbolt layout nor its commit protocol.
2. If the 10K-node measurement shows a repeatable benefit and correctness gates pass, retain only entity IDs through simple read-only fixed-hop traversal. Decode properties and complete records at a predicate, projection, or output boundary. This parallels the execution idea, not Relate's storage format.

Relate reinforces two safeguards already required by the Go design:

- A topology-only path still needs explicit ownership and validity rules. Relate's adjacency design carries ordering, snapshot visibility, tombstones, and bounded delta state; it is not an argument to skip LatticeDB Go record validation or `MaxBytes` admission.
- Derived read structures need a clear durability boundary. Relate rebuilds adjacency from checkpoints and WAL replay. LatticeDB Go's on-disk adjacency is bbolt data committed atomically by its existing transaction; the direct-decoder experiment must retain that transaction and its reopen/recovery guarantees unchanged.

## What does not transfer

Relate is not a bbolt mmap traversal engine. Its authoritative query graph is in memory and durability is WAL plus checkpoint publishing, whereas LatticeDB Go reads graph records from bbolt-backed pages and relies on bbolt's transaction lifetime. Therefore:

- Do not hold a borrowed bbolt value after `ReadBounded` returns, and do not use unsafe strings or slices that can escape the callback.
- Do not invoke a general graph visitor while `ReadBounded` holds its transaction mutex; a visitor can perform a nested read. Decode and validate an owned result inside the callback, then call the visitor after the callback returns.
- Do not infer a WAL/checkpoint, CSR, columnar checkpoint, compaction threshold, or performance result for LatticeDB Go from Relate. Their memory residency, concurrency model, formats, and benchmark workloads differ.

## Acceptance evidence for the Go experiment

Keep the existing direct-decoder gates: corruption and size-limit rejection; record ownership after transaction close; nested-read safety; race coverage; reopen/recovery behavior; and 10K-node query-only latency, bytes/op, and allocations/op measured against an unchanged baseline. A benefit requires repeatable Go measurements under the same fixture and durability settings. No Relate result is used as a benchmark claim.
