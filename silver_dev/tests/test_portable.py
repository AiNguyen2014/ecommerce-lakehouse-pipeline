"""Portable lab must work after moving away from the original repository."""
import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from silver_dev.build_portable import build


class PortableTests(unittest.TestCase):
    def test_relocated_inputs_and_integrity(self):
        with tempfile.TemporaryDirectory() as temp:
            root = build(Path(temp) / 'lab with spaces')
            manifest = json.loads((root / 'checksums.json').read_text())
            for item in manifest:
                path = root / item['path']
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), item['sha256'])
            files = list((root / 'inputs').glob('*/*.json'))
            self.assertEqual(len(files), 3)
            self.assertEqual(sum(len(p.read_text(encoding='utf-8').splitlines()) for p in files), 279)
            compose = (root / 'compose.yaml').read_text()
            self.assertNotIn('../data', compose)
            self.assertNotIn('runtime/lab', compose)
            self.assertIn('context: .', compose)
            self.assertIn('hostname: spark-iceberg-lab\n', compose)
            self.assertIn('"spark-iceberg-lab=127.0.0.1"', compose)
            self.assertFalse((root / 'runtime').exists())
            script = root / 'lab.ps1'
            result = subprocess.run(['powershell', '-NoProfile', '-ExecutionPolicy', 'Bypass',
                                     '-File', str(script), 'verify'], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            files[0].write_bytes(b'changed')
            result = subprocess.run(['powershell', '-NoProfile', '-ExecutionPolicy', 'Bypass',
                                     '-File', str(script), 'verify'], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('Integrity mismatch', result.stderr)


if __name__ == '__main__':
    unittest.main()
