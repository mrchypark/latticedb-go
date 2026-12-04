# Zig v0.19.0 adapter validation

The reference is pinned in [zig-reference.json](../../../scripts/zig-reference.json).
Graph validation used the matching Zig 0.16.0 compiler on Apple M3 macOS arm64,
ReleaseFast, libc and smp_allocator.

[graph-zig.txt](graph-zig.txt) contains a fresh 10K-node disk graph run with
three samples for each of six queries. The adapter checked format 5 and
big-endian ID keys at creation and reopen, then checked row count, expected ID
range and uniqueness for every warmup and timed result. All checks passed.

This run validates the adapter against the new reference. It ran while another
adapter was compiling on the same host, and has no paired new Go measurement.
Its timings must not be used to claim a Go/Zig performance ranking or an
upstream speedup. Historical v0.18.1 results retain their original version.

[vector-tiny-smoke.txt](vector-tiny-smoke.txt) records a Debug build smoke test
with 20 deterministic normalized 128-D vectors and 100 queries. Disk creation,
format/key-order checks, close/reopen, persisted index checks and search passed.
Recall was measured at 100%; the adapter does not require exact recall for ANN.
This tiny fixture does not establish 100K behavior or performance. The local
ReleaseFast vector build was not completed; CI still needs to verify that build
and the full comparison. Adapter hashes are retained alongside these logs.
