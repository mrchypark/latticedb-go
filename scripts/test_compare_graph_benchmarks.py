import unittest
from compare_graph_benchmarks import CASES, report


class ReportTests(unittest.TestCase):
    def inputs(self):
        go, zig = [], []
        for name, rows in CASES.items():
            for i, ns in enumerate((1000000, 2000000, 3000000), 1):
                go.append(f'BenchmarkGraphTraversalDisk/{name}-2 3 {ns} ns/op 100 B/op 5 allocs/op')
                zig.append(f'GRAPH_DISK_V1 name={name} rows={rows} repeat={i} elapsed_ns=1000000')
        return '\n'.join(go), '\n'.join(zig)

    def test_median_and_units(self):
        text = report(*self.inputs())
        self.assertIn('| one_hop | 2.000 | 1.000 | 2.00x | 100 | 5 |', text)

    def test_missing_case_rejected(self):
        go, zig = self.inputs()
        with self.assertRaises(ValueError):
            report(go, '\n'.join(zig.splitlines()[:-1]))

    def test_optional_go_cpu_metric_keeps_wall_comparison(self):
        go, zig = self.inputs()
        self.assertEqual(report(go, zig), report(go.replace(' ns/op', ' ns/op 123456 cpu-ns/op'), zig))

    def test_go_answer_metadata_keeps_wall_and_allocation_metrics(self):
        go, zig = self.inputs()
        decorated = go.replace(
            ' ns/op 100 B/op 5 allocs/op',
            ' ns/op 6459453358823172 answer-digest-53 43524000 cpu-ns/op 9999 expected-rows 100 B/op 5 allocs/op',
        )
        self.assertEqual(report(go, zig), report(decorated, zig))

    def test_wrong_rows_and_duplicates_rejected(self):
        go, zig = self.inputs()
        for bad in (zig.replace('rows=9999', 'rows=9998'), zig + '\n' + zig.splitlines()[0]):
            with self.assertRaises(ValueError):
                report(go, bad)


if __name__ == '__main__':
    unittest.main()
