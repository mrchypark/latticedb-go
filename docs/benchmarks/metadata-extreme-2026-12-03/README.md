# Metadata delete allocation follow-up

The dense 2,304-key delete batch uses **90.5% fewer allocations** and **58.5% fewer allocated bytes** than the previous issue #278 fix. Its commit time median decreases from **8.993 ms to 8.189 ms** in this run. This is a local SDK measurement. It does not establish Rhiza application performance or a change in peak RSS.

## Scope and comparison

The baseline already contains the [first fix](../metadata-delete-2026-12-03/README.md), which removed redundant write-budget lookups. This follow-up changes metadata mutation, snapshot copying and synchronous page commit encoding. It retains synchronization and validation.

Both binaries use the same benchmark, Go 1.27.4, darwin/arm64, Apple M3 and `GOMAXPROCS=2`. The page size is explicitly 4,096 bytes. Each fixture has 256 slot positions, gap 1 or 8, and batch 1 or 8. Values are owned, deterministic 64-byte payloads. Slot 513 remains as a boundary key.

The timed commit phase includes transaction begin, public API deletion staging and durable commit. Fixture creation, seeding and result verification occur outside timing. The rollback phase includes staging and rollback. This surrogate excludes Rhiza receipt JSON, its complete prune algorithm and its CI driver.

Each table entry is the median of ten one-iteration samples. The sequence is before-A, after-A, after-B, before-B, with five samples per block. All final tests finish before timing starts. The shared host can still introduce disk and CPU variation. Median allocation counts can contain half units because each set has ten samples.

## Staging and durable commit

| Gap / batch | Deletes | Before B/op | After B/op | Before allocations | After allocations | Before ms | After ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 512 | 805,496 | 421,616 | 8,457 | 1,301 | 7.054 | 6.941 |
| 1 / 8 | 2304 | 3,506,688 | 1,455,288 | 38,821.5 | 3,707 | 8.993 | 8.189 |
| 8 / 1 | 64 | 143,944 | 90,584 | 1,357 | 401 | 6.771 | 5.972 |
| 8 / 8 | 288 | 463,880 | 246,048 | 4,966 | 881 | 7.562 | 7.008 |

## Staging and rollback

| Gap / batch | Deletes | Before B/op | After B/op | Before allocations | After allocations | Before ms | After ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 512 | 273,120 | 222,424 | 1,500 | 1,011 | 0.217 | 0.150 |
| 1 / 8 | 2304 | 739,600 | 682,536 | 3,652 | 3,123 | 0.505 | 0.469 |
| 8 / 1 | 64 | 54,296 | 41,000 | 311 | 195 | 0.034 | 0.021 |
| 8 / 8 | 288 | 162,880 | 128,472 | 960 | 629 | 0.194 | 0.083 |

## Timing limits

All four commit medians decrease in this run, by about 1.6–11.8%. The ranges overlap. These measurements do not establish a general latency guarantee. Fsync remains enabled. No runtime GC setting or write-budget limit changes.

| Gap / batch | Before commit ms range | After commit ms range |
|---|---:|---:|
| 1 / 1 | 6.790–7.974 | 5.506–8.150 |
| 1 / 8 | 8.031–9.811 | 7.831–10.066 |
| 8 / 1 | 5.871–7.913 | 5.914–7.097 |
| 8 / 8 | 5.814–9.828 | 5.312–7.919 |

Raw samples: [before-A](before-a.txt), [before-B](before-b.txt), [after-A](after-a.txt), [after-B](after-b.txt). Allocated bytes are cumulative B/op, not live heap or resident memory.

## Changes and ownership

- `DeleteChecked` validates a borrowed value and deletes its exact key with one `Seek`. Missing keys cannot delete the successor key.
- The existing transaction cursor cache retains the B-tree search stack. Every `Seek` starts from the current root. Savepoint rollback and transaction close clear the cache.
- Metadata validation reads borrowed fields without constructing heap decoder objects. The existing record parser still checks size, header and CRC. Field limits, varint failures, trailing bytes, key hash and collision checks remain.
- A separate delete helper keeps its digest on the stack. The put path still transfers fresh encoded bytes to bbolt.
- `AppMetadata` uses 256 direct map buckets. Forked writers copy a touched bucket once. Existing snapshots keep immutable maps and values.
- The engine packs owned keys and values into blocks of at most 64KiB. A larger individual field gets its own exact-size block. Each published slice has capacity equal to length. Nil and empty values remain distinct.
- General WAL deltas continue to own metadata bytes. Page commits borrow them only until synchronous serialization completes. They copy and sort the change structs without reordering the caller's slice.
- Page commits encode payload and header into one owned frame buffer. Frame bytes, feature markers and history remain identical to the established encoding.

## Profile evidence

The profiles use `memprofilerate=1` on a separate dense commit run. Their totals include untimed fixture seeding and verification. Do not interpret their total percentages as timed operation percentages.

In the final profile, all 2,304 deletes together allocate three cursor search-stack objects and one cached cursor. bbolt node materialization still allocates 373 objects. The previous separate delete path allocates 7,285 objects, plus the old validation lookup and owned decode. The isolated validator regression confirms zero allocations for a valid record. General metadata reads continue to return owned bytes.

Across seeding and deletion together, engine metadata change conversion falls from 6,918 allocations to seven. Page delta construction falls from 11,567 allocations to two. These counts explain removed copies, but include more than the timed delete batch.

See [before call paths](before-callpaths.txt), [after call paths](after-callpaths.txt), [before allocation objects](before-alloc_objects.txt), [after allocation objects](after-alloc_objects.txt), [before allocation bytes](before-alloc_space.txt) and [after allocation bytes](after-alloc_space.txt).

## Final verification

- [Full tests](test-all.txt) pass.
- [Complete pagestore and store race tests](test-race-store.txt) pass.
- [Selected engine race tests](test-race-engine.txt) pass for metadata, page storage, ordered updates and savepoints. This is not a complete engine race run.
- [Conformance race tests](test-conformance-race.txt) and `go vet ./...` pass.
- The pagestore test binary compiles for js/wasm. This only checks the unsupported-platform stub build.
- `git diff --check` passes.
- Independent review finds no remaining correctness defect in these changes.

Regression coverage includes corrupted-record rollback, callback-error rollback, commit-outcome fencing, immutable pinned snapshots and reopen persistence. New tests cover successor keys, empty keys, read-only transactions, nested buckets, savepoint budgets and cached cursors after mutation or rollback. Differential validation checks exact errors for malformed varints, CRC, lengths and trailing data. Packed blocks cross 64KiB boundaries through public engine writes and reopen, with mixed puts, deletes, nil and empty values. Store tests compare exact WAL frames, history and reopened archive outbox bytes.

No disk format migration, synchronization reduction, unsafe string conversion or application-level benchmark claim is part of this change. The issue remains open until integration.

## Reproduction and provenance

[Source hashes](source-sha256.json) identify the before and after production sources, unchanged benchmark and executable hashes. [The optimization patch](optimization.patch) isolates this follow-up from earlier uncommitted work. The patch uses zero context lines. Use `git apply --unidiff-zero` when applying it. The baseline uses the five pre-change source files through a Go overlay. Unused new helpers do not participate in baseline execution. The repository HEAD alone does not reproduce that baseline.

Compile the engine test binary for each source variant, then run each block sequentially:

```sh
go test -c -o /tmp/metadata.test ./internal/engine
GOMAXPROCS=2 /tmp/metadata.test -test.run '^$' \
  -test.bench '^BenchmarkAppMetadataPruneDeleteDisk$' \
  -test.benchtime=1x -test.count=5
```

Use the same benchmark source and page size for both variants. Apply the reverse patch only in an isolated source copy to reconstruct the baseline, or supply those source files with `go test -overlay`. Keep the four sample blocks and report both phases.

[Verification commands](verification-commands.txt) record the final check selection. For allocation profiles, add `-test.memprofilerate=1 -test.memprofile=/tmp/metadata.mem` on a separate run. Read the profile with `go tool pprof -alloc_objects` or `-alloc_space`. Profiler timestamps use the execution host clock.

Archived text logs retain the measured values. Trailing whitespace from tool output was removed before commit.
