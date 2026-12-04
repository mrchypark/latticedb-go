"""Check that CI cannot reuse resident or historical Zig comparison results."""
import json
from pathlib import Path
import unittest

class ZigBenchmarkConfigTest(unittest.TestCase):
    def test_public_disk_inputs_are_fresh(self):
        workflow = (Path(__file__).resolve().parents[1] / '.github/workflows/benchmark.yml').read_text(encoding='utf-8')
        self.assertNotIn('ZIG_REUSED', workflow)
        self.assertIn('-zig-fresh=true', workflow)
        self.assertIn('BenchmarkVectorSearchDisk128D', workflow)
        self.assertIn('LATTICEDB_VECTOR_FIXTURE_DIR=', workflow)
        self.assertIn('scripts/vector-disk-zig.zig', workflow)
        self.assertIn('results/fixtures/vectors-100000.bin', workflow)
        self.assertIn('vector-fixture-sha256.txt', workflow)
        self.assertIn('zig-adapter-sha256.txt', workflow)
        self.assertIn('sha256sum --check', workflow)

    def test_reference_is_exact_and_verified(self):
        root = Path(__file__).resolve().parents[1]
        reference = json.loads((root / 'scripts/zig-reference.json').read_text())
        self.assertEqual(reference['repository'], 'jeffhajewski/latticedb')
        self.assertEqual(reference['tag'], 'v' + reference['version'])
        self.assertRegex(reference['commit'], r'^[0-9a-f]{40}$')
        self.assertEqual(reference['version'], '0.19.0')
        self.assertEqual(reference['zig_version'], '0.16.0')
        self.assertEqual(reference['new_database_format'], 5)
        self.assertEqual(reference['id_keys'], 'big')
        workflow = (root / '.github/workflows/benchmark.yml').read_text()
        self.assertNotIn('Resolve latest Zig reference', workflow)
        self.assertIn('[[ "$zig_ref" == "$expected_zig_ref" ]]', workflow)
        self.assertIn('[[ "$zig_version" == "$expected_zig_version" ]]', workflow)
        self.assertIn('results/zig-reference.json', workflow)
        self.assertIn('graph-adapter-sha256.txt', workflow)
        self.assertIn('format=5;id-keys=big', workflow)

if __name__ == '__main__':
    unittest.main()
