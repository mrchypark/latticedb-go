# Group commit

`DB.Batch` and `DB.BatchContext` coalesce independent concurrent write
requests into a single transaction. A successful group shares one physical
commit; a callback failure rolls back the group in full. This is not a
sequence of independently committed transactions.

## Coalescing rules

- A batch collects pending callbacks during a first-collection window of
  up to 1 ms after the first call joins. Reaching 32 queued triggers an
  immediate flush. The queue holds up to **32 waiting** requests even if
  zero are executing; beyond this limit → `ErrResourceLimit`.
- Callbacks in a group run sequentially against the same managed transaction
  and observe earlier callbacks’ mutations. A committed group shares one commit ID.

## Durability

Success is returned only after the transaction's durable commit completes,
with the same backend behavior as `Update`. The legacy WAL backend synchronizes
the WAL; the page backend commits through bbolt. The benchmark below measures
the legacy WAL backend and must not be interpreted as a page-backend result.

## Error and cancellation semantics

- **Any callback error, cancellation observed before commit, or
  `runtime.Goexit` aborts the whole group.** Errors may originate from a peer. No automatic retries.
- **Cancel after commit begins** may still return `nil` or
  `ErrCommitOutcomeUnknown` — same as `Update`. An unknown outcome fences
  further writes until reopen; recovery may find the entire group or none of it.
- **Context cancelled but callback running:** the caller must wait until
  the callback returns; cancellation does not interrupt in-flight work.
- **Callback panic:** reraised on the own-Batch caller after rollback.
  Peer callbacks receive a group-level error.

## Relationship to existing API

- `Begin(false)`, `Update`, `UpdateContext` fail fast
  with `ErrWriteTxActive` when a write transaction is already active.
  Readers continue to see the previous committed snapshot during the batch.
- `BeginWriteContext` retains its waiting-for-writer contract; callers
  may block until ctx is cancelled.
- `Batch`/`BatchContext` callbacks must not retain the provided `Tx`
  after the callback returns or start a nested batch on the same `DB`.
  Callbacks must not perform irreversible external side-effects because
  the group may be rolled back by a peer.

## Queue-full and close

- Queue full → immediate `ErrResourceLimit`.
- When `Close` wins the writer slot, pending batch requests receive
  `ErrDatabaseClosed` without invoking their callback. Active batches
  count as `activeTx`; normal close behaviour applies.

## Single-caller path

A sequential single caller still incurs the 1 ms collection delay with
no amortisation benefit. Use `Update` or `UpdateContext` instead.

## Ordered independent updates

`DB.OrderedUpdate` and `DB.OrderedUpdateContext` accept up to 32 callbacks
on a page-backed database. Callbacks run once, in order. Each accepted
callback sees earlier accepted changes; a rejected callback is discarded and
later callbacks continue. Accepted changes share one physical page commit.

Each result reports whether the callback ran, its outcome, its error, and the
commit ID for a committed callback. A non-nil group error leaves all results
unsettled: even a rejection may have depended on earlier tentative changes.
`ErrCommitOutcomeUnknown` means the group may have committed. Reopen the
database and inspect application receipts before deciding whether to retry.

`OrderedUpdate` can reject an item after its callback returns nil, including
when page preparation exceeds a resource limit. It can then execute and commit
a later callback before returning the results. A caller cannot use its result
slice to record the rejection before that later callback.

Callers requiring that ordering can use `OrderedUpdateStopOnRejection` or its
context form. At the first rejected item, these methods stop before the next
callback and roll back the entire group before the physical commit. They
return `ErrOrderedUpdateRejected`; all item outcomes remain unsettled and the
triggering item's error is retained in its result. If rollback itself fails,
the database is fenced and returns `ErrRecoveryRequired` instead. The existing
`OrderedUpdate` behavior remains unchanged. Node and edge ID reservations can
still leave gaps, as with a rolled-back `Update`.

The triggering error may depend on the tentative prefix that was rolled back.
It is not a durable rejection receipt. Restart from the last durable application
checkpoint, re-evaluate the prefix and command in order using the original
request IDs, and commit any rejection receipt and progress atomically before
applying the suffix. A resource-limit rejection can depend on cumulative group
work; retrying with smaller groups or serial `Update` may be appropriate. Do not
automatically rerun callbacks or treat an unknown commit outcome as an abort:
reopen and reconcile existing receipts first. This API does not itself create
or persist rejection receipts.

For an in-group receipt, `OrderedUpdateItems` accepts an `Apply` and an
optional `OnReject` callback per item. A handler runs against a fresh
transaction after the rejected changes are discarded. It sees accepted
predecessors and can write the application's rejection receipt; the next item
runs only after that handler has passed validation and page preparation. The
receipt is visible to the next item but becomes durable only when the shared
commit and required publication complete.

A nil handler or any handler failure aborts the whole group before a later
item runs. The handler uses the same cumulative resource budgets, so recording
a receipt is not guaranteed under exhaustion. A rejected result retains the
original error and has no command commit ID; an accepted handler consumes a
logical commit ID, so successful command IDs can have gaps. Even a group with
only handled rejections can commit handler effects. Callers must preserve
canonical receipts for duplicate request IDs, avoid external side effects in
callbacks, and reconcile receipts after any unknown commit outcome.
Resource-limit causes can depend on group composition. The application must
decide whether they represent a durable command rejection; otherwise the handler
should return an error and let the group abort for recovery or a smaller batch.

Cancellation before the physical commit aborts the group; cancellation does
not interrupt a callback or prove that an already-started commit failed.
Callbacks must not retain their transaction, begin another write on the same
database, or perform external side effects that depend on rollback. The
savepoint journal is limited to 16 MiB per group. This limit and ordinary
database resource limits may reject an individual callback. The group also
has a 64 MiB conservative page-write work budget. This is an admission
measure, not a limit on process memory. Intermediate graph states and memory
allocated by callbacks are not bounded by that budget.

## Measured batching effect

Apple M3, darwin/arm64, median of three 100-iteration runs. Each iteration
creates 32 nodes, either through 32 sequential `Update` calls or 32 concurrent
`Batch` calls. Both modes use the same `os.File.Sync` WAL hook to count actual
synchronizations. These filesystem-dependent timings do not predict every
platform's default synchronization latency.

| Metric | Individual | Batch |
|---|---:|---:|
| Time per request | 2,789,671 ns | 136,311 ns |
| WAL synchronizations per request | 1 | 0.03125 |
| Allocated bytes per 32 requests | 424,602 | 266,183 |
| Allocations per 32 requests | 2,017 | 1,347 |

Timer scheduling can split a group: one run used 101 synchronizations for
3,200 requests rather than 100. All requests were acknowledged durably.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkGroupCommit$' -benchtime=100x -count=3 -benchmem
```
