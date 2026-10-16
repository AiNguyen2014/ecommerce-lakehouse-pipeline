import sys
import tempfile
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


class StorageTests(unittest.TestCase):
    def test_central_and_legacy_paths_are_explicit(self):
        from common.paths import source_paths
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = source_paths('shop', types.SimpleNamespace(data_root=root / 'data'), root / 'code/shop')
            self.assertEqual(paths['raw'], root / 'data/raw/shop')
            self.assertEqual(paths['processed'], root / 'data/processed/shop')
            self.assertEqual(paths['logs'], root / 'data/logs/crawlers/shop')
            self.assertEqual(paths['ownership'], root / 'data/state/orchestration/shop')
            legacy = source_paths('shop', types.SimpleNamespace(), root / 'legacy')
            self.assertEqual(legacy['raw'], root / 'legacy/data/raw')

    def test_cli_default_is_project_data_and_override_is_respected(self):
        from common.cli import build_parser
        parser = build_parser('shop')
        self.assertEqual(parser.parse_args([]).data_root.name, 'data')
        self.assertEqual(parser.parse_args(['--data-root', 'custom']).data_root, Path('custom'))
