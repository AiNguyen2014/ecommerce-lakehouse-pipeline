import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.writer import StreamingWriter, SCHEMA_FIELDS


def record(index=1):
    result = dict.fromkeys(SCHEMA_FIELDS)
    result.update(source='test', category='laptop', item_id=str(index), product_name='Laptop')
    return result


class StreamingWriterTests(unittest.TestCase):
    def test_finalize_only_after_both_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with StreamingWriter(root, 'laptop', flush_every=2) as writer:
                for index in range(5):
                    writer.append(record(index))
                self.assertFalse((root / '_SUCCESS_laptop').exists())
                self.assertFalse((root / 'products_laptop.json').exists())
                writer.finalize()
            rows = (root / 'products_laptop.json').read_text(encoding='utf-8').splitlines()
            self.assertEqual(len(rows), 5)
            self.assertEqual(list(json.loads(rows[0])), SCHEMA_FIELDS)
            self.assertTrue((root / 'products_laptop.csv').read_bytes().startswith(b'\xef\xbb\xbf'))
            self.assertTrue((root / '_SUCCESS_laptop').exists())

    def test_crash_keeps_only_inprogress(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(RuntimeError):
                with StreamingWriter(root, 'laptop') as writer:
                    writer.append(record())
                    raise RuntimeError('crash')
            self.assertFalse((root / '_SUCCESS_laptop').exists())
            self.assertFalse((root / 'products_laptop.json').exists())
            self.assertTrue((root / '_inprogress_products_laptop.json').exists())

    def test_existing_final_is_protected_and_other_categories_coexist(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with StreamingWriter(root, 'laptop') as writer:
                writer.append(record())
                writer.finalize()
            original = (root / 'products_laptop.json').read_bytes()
            with self.assertRaises(FileExistsError):
                with StreamingWriter(root, 'laptop'):
                    pass
            with StreamingWriter(root, 'tablet') as writer:
                writer.finalize()
            self.assertEqual((root / 'products_laptop.json').read_bytes(), original)
            self.assertTrue((root / '_SUCCESS_tablet').exists())

    def test_schema_failure_cannot_finalize(self):
        with tempfile.TemporaryDirectory() as directory:
            with StreamingWriter(Path(directory), 'laptop') as writer:
                with self.assertRaises(ValueError):
                    writer.append({'item_id': '1'})
            self.assertFalse((Path(directory) / '_SUCCESS_laptop').exists())

    def test_retry_after_interruption_and_second_rename_failure(self):
        import os
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with StreamingWriter(root, 'laptop') as writer:
                writer.append(record(1))
            abandoned = (root / '_inprogress_products_laptop.json').read_bytes()
            real_replace = os.replace
            calls = 0
            def replace(source, target):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise OSError('simulated CSV rename failure')
                real_replace(source, target)
            with StreamingWriter(root, 'laptop') as writer:
                writer.append(record(2))
                with patch('common.writer.os.replace', side_effect=replace), self.assertRaises(OSError):
                    writer.finalize()
            self.assertFalse((root / '_SUCCESS_laptop').exists())
            self.assertFalse((root / 'products_laptop.json').exists())
            self.assertEqual((root / '_inprogress_products_laptop.json').read_bytes(), abandoned)
            with StreamingWriter(root, 'laptop') as writer:
                writer.append(record(3))
                writer.finalize()
            rows = (root / 'products_laptop.json').read_text(encoding='utf-8').splitlines()
            self.assertEqual(len(rows), 1)
            self.assertEqual(json.loads(rows[0])['item_id'], '3')
