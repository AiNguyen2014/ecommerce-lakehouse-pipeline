import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.cli import ensure_new_batch
from common.config import validate_categories


class ConfigTests(unittest.TestCase):
    def test_invalid_metadata_is_rejected(self):
        valid = dict(name='Laptop', url='https://example.test/laptop', enabled=True,
                     schedule_tier='daily', max_pages=None, priority=10)
        validate_categories({'laptop': valid})
        for field, value in [('enabled', 1), ('max_pages', 0), ('priority', '10'),
                             ('schedule_tier', 'hourly'), ('url', 'file:///private')]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_categories({'laptop': {**valid, field: value}})

    def test_existing_data_remains_untouched(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw = root / 'raw'
            output = root / 'output'
            raw.mkdir()
            file = raw / 'laptop.html'
            file.write_text('historical raw', encoding='utf-8')
            with self.assertRaises(ValueError):
                ensure_new_batch(raw, output)
            ensure_new_batch(raw, output, parse_only=True)
            output.mkdir()
            marker = output / '_SUCCESS'
            marker.write_bytes(b'')
            with self.assertRaises(ValueError):
                ensure_new_batch(raw, output, parse_only=True)
            self.assertEqual(file.read_text(encoding='utf-8'), 'historical raw')
            self.assertTrue(marker.exists())
