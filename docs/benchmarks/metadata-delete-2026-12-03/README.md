# Issue 278: metadata deletion allocation regression

Checked on 2026-12-03: the repository has one open issue, [#278](https://github.com/mrchypark/latticedb-go/issues/278). The fix is implemented and verified locally. This report does not claim that a released SDK or Rhiza's application has been updated.

## Cause and change

The metadata API itself did not change between v0.13.0 and v0.15.0. The [ordered-write commit](https://github.com/mrchypark/latticedb-go/commit/316a4b11fa852bcdffbecd9e08e361bab643d714) added an unconditional previous-value lookup and mutation-work calculation to `pagestore.Tx.Put/Delete`, including ordinary transactions without a write budget or savepoint.

The affected path is `DB.Update → DeleteAppMetadata → commitPages → PageCommit → PutMetadata(remove=true) → pagestore.Tx.Delete`. The SDK already reads and validates the metadata record in `PutMetadata`. The lower-level extra lookup serves undo-work admission, not metadata integrity validation.

The fix calculates mutation work only when a write budget is enabled. It reads the previous value for that calculation only when a savepoint is active. Savepoint before-image capture remains unconditional when a savepoint exists. The metadata CRC/hash checks, byte ownership, write statistics, commit/sync, rollback and recovery fencing remain in their existing paths. No bulk API or caller changes are needed.

## Allocation profile

With 2,304 deletes and 4KiB pages, the before profile attributes 6,912 allocations to the unnecessary `Bucket.Get` and 2,304 to `mutationWork → DB.Info`. Those **9,216 allocations disappear** after the change. The remaining 7,285 allocations inside `Tx.Delete` come from the actual `Bucket.Delete` operation in both profiles.

The full allocation profiles also contain setup and verification. The extracts deliberately focus on the `Tx.Delete` call path; they are not query-only CPU profiles or total prune CPU percentages. See [before-4k-delete.txt](before-4k-delete.txt), [after-4k-delete.txt](after-4k-delete.txt), and their `.mem` profiles. The profile run is separate from timed runs and records every allocation.

Native macOS 16KiB pages initially showed three removable allocations per key. The pinned 4KiB fixture has a deeper B-tree and shows four, matching the scale of the Linux report. This difference is why page size is explicit in the final fixture.

## SDK reproduction and measurements

Both binaries use the same working tree and benchmark. A Go overlay restores only the original `internal/pagestore/pagestore.go` for the before binary. This isolates the fix from the other pending graph/maintenance changes. Provenance and source/binary hashes are in [provenance.json](provenance.json).

Environment: Apple M3, macOS arm64, Go 1.27.4, bbolt 1.5.0, GOMAXPROCS=2, 4KiB pages, existing default durability. Each fixture has 256 slots beginning at 257; gap selects populated slots and batch selects requests per populated slot. Deletes include each populated slot key and its request keys. Slot 513's boundary metadata must survive. Payloads are deterministic owned 64-byte values.

This is an SDK-level surrogate for the reported metadata deletion phase. It does not run Rhiza receipt JSON parsing, its full prune algorithm, original-byte accounting, or its CI-only driver. The fixed upstream reference is [0217ea6a](https://github.com/mrchypark/rhiza/tree/0217ea6a4ca614401d6dedd1a5652e29a0ee919b). Rhiza's published CI must be rerun with an integrated SDK revision before claiming its application-level speedup.

Each row below is the median of ten one-iteration samples. The sequence is five before samples, ten after samples, five before samples, with fresh fixtures and seed/verification outside timing. The separate commit-only sequence starts after our tests finish, but the host is shared and is not idle. Allocated bytes are cumulative per operation, not peak RSS.

| Gap / batch | Deletes | Before B/op | After B/op | Before allocations | After allocations | Before ms | After ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 512 | 848768 | 803224 | 9998 | 8456 | 9.213 | 16.319 |
| 1 / 8 | 2304 | 3929692 | 3502720 | 48045 | 38823 | 27.683 | 25.394 |
| 8 / 1 | 64 | 148000 | 142248 | 1554 | 1356 | 7.909 | 8.587 |
| 8 / 8 | 288 | 487808 | 462344 | 5835 | 4965 | 10.396 | 9.446 |

The dense case reduces allocated bytes by about 10.9% and allocations by 19.2%. Its reduction of about 9.2K allocations agrees with the profile. Smaller fixtures have shallower trees and different fixed overheads.

**Latency is mixed.** The 1/1 condition is slower in this local run, while 1/8 and 8/8 are faster. The before/after ranges are 6.81–13.34 / 7.87–27.59 ms, 20.60–90.69 / 15.59–86.69 ms, 6.53–12.04 / 6.17–20.55 ms and 7.86–63.98 / 8.01–23.00 ms. These observations do not establish a general latency improvement or resolve the application-level timing question. No synchronization was removed to improve the numbers.

The mutation-staging/rollback phase has identical allocations in both binaries for all four conditions: 1,500, 3,652, 311 and 960 allocations/op. This localizes the removed cost to physical commit, rather than public `DeleteAppMetadata` staging or map cloning. [matched-before.txt](matched-before.txt) and [matched-after.txt](matched-after.txt) include both phases and overlapped test activity; [quiet-before.txt](quiet-before.txt) and [quiet-after.txt](quiet-after.txt) contain the separate commit-only sequence above.

## Regression verification

- The new cursor-count regression fails before the fix in all four put/delete × budget/no-budget cases: two cursors versus one native mutation. It passes after the fix without relying on compiler-specific allocation thresholds. See [regression-before.txt](regression-before.txt).
- The complete pagestore suite passes, including savepoint admission, undo and snapshot-growth limits.
- New metadata tests pass for callback-error rollback, immutable pinned snapshots, caller-owned key/read buffers, corrupted-record rollback of an earlier deletion, reopen persistence, commit failure and `ErrRecoveryRequired` fencing. The successful pinned fixture stays within the existing mmap growth ceiling; that ceiling is not increased.
- [Full `go test ./...`](test-all.txt), [related race tests](test-race.txt), [conformance](test-conformance.txt), and `go vet ./...` pass. The race selection covers pagestore mutations, savepoints, write budgets, application metadata, page transactions and ordered updates.
- Independent review found no correctness defect in the final change.

The GitHub issue remains open until the fix is integrated. No issue comment, remote closure, release, Rhiza product change or cloud operation was performed.

## Reproduction

```
go test -c -o /tmp/metadata.test ./internal/engine
GOMAXPROCS=2 /tmp/metadata.test -test.run '^$' \
  -test.bench '^BenchmarkAppMetadataPruneDeleteDisk$' \
  -test.benchtime=1x -test.count=5
go test ./internal/pagestore
go test ./internal/engine -run '^TestMetadataDelete' -count=1
```

For before/after comparison, build the before binary with a Go overlay mapping only `internal/pagestore/pagestore.go` to the pre-fix file from the recorded base commit. Use the identical benchmark file and fixed page size for both variants. Alternate binaries, retain raw samples, and report the staging and commit phases separately.
