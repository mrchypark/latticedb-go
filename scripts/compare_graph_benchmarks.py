"""Compare warm public disk Cypher queries; allocated bytes are not RSS."""
import argparse
from pathlib import Path
import re
from statistics import median

CASES = {'one_hop': 9999, 'two_hop': 9998,
         'anchored_one_hop': 1, 'anchored_two_hop': 1,
         'anchored_one_hop_ordered': 1, 'anchored_two_hop_ordered': 1}


def report(go_text, zig_text):
    go = {}
    for line in go_text.splitlines():
        line = re.sub(r'\s+[\d.]+ cpu-ns/op(?=\s|$)', '', line)
        match = re.fullmatch(r'BenchmarkGraphTraversalDisk/(\w+)-\d+\s+\d+\s+([\d.]+) ns/op(?:\s+\S+\s+\S+)*?\s+(\d+) B/op\s+(\d+) allocs/op\s*', line)
        if match:
            name, ns, size, allocs = match.groups()
            go.setdefault(name, []).append((float(ns), int(size), int(allocs)))
    zig = {}
    for line in zig_text.splitlines():
        match = re.fullmatch(r'GRAPH_DISK_V1 name=(\w+) rows=(\d+) repeat=(\d+) elapsed_ns=(\d+)', line)
        if match:
            name, rows, repeat, ns = match.groups()
            if name not in CASES or int(rows) != CASES[name] or int(ns) <= 0:
                raise ValueError('invalid Zig graph result: ' + line)
            samples = zig.setdefault(name, {})
            if repeat in samples:
                raise ValueError('duplicate Zig repetition: ' + line)
            samples[repeat] = int(ns)
    lines = ['# Go vs Zig: disk graph traversal (10K nodes)', '',
             '| Query | Go median ms | Zig median ms | Go/Zig | Go B/op | Go allocs/op | Go range ms | Zig range ms |',
             '|---|---:|---:|---:|---:|---:|---:|---:|']
    for name in CASES:
        if len(go.get(name, [])) < 3 or len(zig.get(name, {})) < 3:
            raise ValueError('missing three samples for ' + name)
        ns, size, allocs = [median(values) for values in zip(*go[name])]
        zig_ns = median(zig[name].values())
        if ns <= 0:
            raise ValueError('invalid Go graph timing')
        lines.append(f'| {name} | {ns / 1e6:.3f} | {zig_ns / 1e6:.3f} | {ns / zig_ns:.2f}x | {size:.0f} | {allocs:.0f} | {min(x[0] for x in go[name]) / 1e6:.3f}–{max(x[0] for x in go[name]) / 1e6:.3f} | {min(zig[name].values()) / 1e6:.3f}–{max(zig[name].values()) / 1e6:.3f} |')
    lines.extend(['', 'Warm public Cypher queries after close/reopen on a 10K-node chain. '
                  'Fixture setup and result validation are outside timing. Go samples average the benchmark iterations recorded in the raw output; '
                  'Zig samples time individual invocations and exclude result deallocation. '
                  'Runtime allocation/GC and storage implementations differ. '
                  'Shared-host timing can vary substantially; median ratios alone do not establish superiority. '
                  'These are query wall times, not CPU utilization, cold-cache latency, or peak RSS.'])
    return '\n'.join(lines) + '\n'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--go', required=True)
    parser.add_argument('--zig', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    Path(args.output).write_text(report(Path(args.go).read_text(), Path(args.zig).read_text()))
