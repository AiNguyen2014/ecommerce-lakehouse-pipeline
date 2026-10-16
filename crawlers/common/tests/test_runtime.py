import contextlib
import io
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.runtime import execute
from common.writer import SCHEMA_FIELDS


class RuntimeSafetyTests(unittest.TestCase):
    def args(self):
        return types.SimpleNamespace(output_root=None, batch_date='2026-10-10', batch_id='20261010T000000Z',
                                     run_id='20261010T000000Z', category='laptop', mode='full',
                                     max_memory_mb=1500, min_free_disk_gb=2, log_level='ERROR')

    def test_low_disk_fails_before_runtime_import_and_creating_output(self):
        with tempfile.TemporaryDirectory() as directory, patch('common.runtime.free_disk_gb', return_value=0), \
             patch('common.runtime.importlib.import_module') as imports, contextlib.redirect_stdout(io.StringIO()) as stdout:
            root = Path(directory)
            self.assertEqual(execute('test', self.args(), root), 1)
            imports.assert_not_called()
            self.assertFalse((root / 'data').exists())
            self.assertEqual(json.loads(stdout.getvalue())['status'], 'failed')

    def test_failed_pipeline_retains_raw_and_retries_without_duplicates(self):
        args = self.args()
        calls = [0]
        def pipeline(ctx):
            calls[0] += 1
            ctx.save_raw(ctx.raw_dir / 'laptop/page-0001.html', 'unchanged raw')
            record = dict.fromkeys(SCHEMA_FIELDS)
            record.update(source='test', category='laptop', item_id='1', product_name='Laptop')
            ctx.emit(record)
            ctx.finish_page(1)
            if calls[0] == 1:
                raise RuntimeError('injected failure')
        with tempfile.TemporaryDirectory() as directory, \
             patch('common.runtime.importlib.import_module', return_value=types.SimpleNamespace(run=pipeline)), \
             contextlib.redirect_stdout(io.StringIO()):
            root = Path(directory)
            self.assertEqual(execute('test', args, root), 1)
            output = root / 'data/processed/ingest_date=2026-10-10/batch=20261010T000000Z'
            self.assertFalse((output / '_SUCCESS_laptop').exists())
            raw = next((root / 'data/raw').rglob('*.html'))
            original = raw.read_bytes()
            self.assertEqual(execute('test', args, root), 0)
            self.assertEqual(raw.read_bytes(), original)
            rows = (output / 'products_laptop.json').read_text(encoding='utf-8').splitlines()
            self.assertEqual(len(rows), 1)
            self.assertTrue((output / '_SUCCESS_laptop').exists())
            self.assertEqual(execute('test', args, root), 1)
            self.assertEqual(calls[0], 2)  # Finalized retry fails before running the pipeline.


class CatalogCompletionTests(unittest.TestCase):
    args = RuntimeSafetyTests.args
    def test_full_catalog_without_terminal_evidence_never_publishes(self):
        args = self.args()
        args.until_end = True
        with tempfile.TemporaryDirectory() as directory, \
             patch('common.runtime.importlib.import_module', return_value=types.SimpleNamespace(run=lambda ctx: None)), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(execute('test',args,Path(directory)),1)
            self.assertFalse(list(Path(directory).rglob('_SUCCESS_*')))

    def test_full_catalog_proof_is_published_only_with_marker_and_matching_count(self):
        args = self.args()
        args.until_end = True
        def pipeline(ctx):
            ctx.expected_catalog_count = 0
            ctx.mark_catalog_end('api_empty_page')
        with tempfile.TemporaryDirectory() as directory, \
             patch('common.runtime.importlib.import_module', return_value=types.SimpleNamespace(run=pipeline)), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(execute('test',args,Path(directory)),0)
            proof = json.loads(next(Path(directory).rglob('_CATALOG_*.json')).read_text())
            self.assertTrue(proof['coverage_complete'])
            self.assertEqual(proof['records'],0)
            self.assertEqual(len(list(Path(directory).rglob('_SUCCESS_*'))),1)
