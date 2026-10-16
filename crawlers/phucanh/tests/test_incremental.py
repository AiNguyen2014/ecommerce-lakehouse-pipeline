"""End-to-end offline pilot: HTTP seams, real parser, writer and SQLite ledger."""
import contextlib
import io
import json
from pathlib import Path
import sys
import subprocess
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent))
from src.incremental import execute
from src.parser import parse_product_detail
from src.product_detail_crawler import detail_path
from src.incremental_state import Ledger
from common.writer import SCHEMA_FIELDS, StreamingWriter


class IncrementalPipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.listing = (ROOT / 'tests/fixtures/listing.html').read_text(encoding='utf-8')
        self.detail = (ROOT / 'tests/fixtures/detail.html').read_text(encoding='utf-8')
        self.price = 26990000
        self.listing_calls = self.detail_calls = 0
        self.clock = 1000
        self.controls = ''
        self.detail_error = None

    def args(self, batch, **overrides):
        args = dict(output_root=self.root / 'processed', state_path=self.root / 'ledger.sqlite3',
                    batch_date='2026-10-13', batch_id=batch, run_id=batch,
                    category='laptop', mode='incremental', max_memory_mb=512,
                    min_free_disk_gb=0, log_level='ERROR', parse_only=False,
                    listing_only=False, max_products=1, max_pages=1, start_page=1, end_page=1,
                    detail_refresh_hours=1, timeout=25, max_retries=0, delay_ms=0)
        return SimpleNamespace(**(args | overrides))

    def fetch_listing(self, *args, **kwargs):
        self.listing_calls += 1
        return self.listing.replace('26.990.000', f'{self.price:,}'.replace(',', '.')) + self.controls

    def fetch_detail(self, product, raw_dir, session, parse_only=False, **options):
        path = detail_path(product['product_url'], raw_dir)
        if not parse_only:
            self.detail_calls += 1
            if self.detail_error:
                raise self.detail_error
            path.parent.mkdir(parents=True, exist_ok=True)
            html = self.detail.replace('62492', str(product['product_id']))
            original_slug = 'laptop-hp-gaming-victus-15-fa2452tx-d44vlpa.html'
            html = html.replace(original_slug, product['product_url'].rsplit('/', 1)[-1])
            price = self.price if str(product['product_id']) == '62492' else 26990000
            path.write_text(html.replace('26990000', str(price)), encoding='utf-8')
        return parse_product_detail(path.read_text(encoding='utf-8'), product)

    def run_batch(self, batch, **overrides):
        with patch('src.incremental.fetch_html', side_effect=self.fetch_listing), \
             patch('src.incremental.crawl_product_detail', side_effect=self.fetch_detail), \
             patch('src.incremental.time.time', side_effect=lambda: self.clock), \
             contextlib.redirect_stdout(io.StringIO()) as out:
            status = execute(self.args(batch, **overrides), self.root)
        summary = json.loads(out.getvalue().splitlines()[-1])
        directory = self.root / 'processed/ingest_date=2026-10-13' / ('batch=' + batch)
        return status, summary, directory

    def test_baseline_stable_run_one_price_change_and_replay(self):
        status, summary, baseline = self.run_batch('baseline')
        self.assertEqual(status, 0)
        self.assertEqual(summary['records_emitted'], 1)
        self.assertEqual(self.detail_calls, 1)
        record = json.loads((baseline / 'products_laptop.json').read_text(encoding='utf-8'))
        self.assertEqual(set(record), set(SCHEMA_FIELDS))
        self.assertTrue(record['specifications'])
        self.assertTrue((baseline / 'products_laptop.csv').read_bytes().startswith(b'\xef\xbb\xbf'))
        self.clock += 10
        status, summary, stable = self.run_batch('stable')
        self.assertEqual(status, 0)
        self.assertEqual(summary['records_emitted'], 0)
        self.assertEqual(summary['metrics']['reused'], 1)
        self.assertEqual(self.detail_calls, 1)
        self.assertEqual((stable / 'products_laptop.json').read_bytes(), b'')
        self.price = 28490000
        self.clock += 10
        status, summary, changed = self.run_batch('changed')
        self.assertEqual(status, 0)
        self.assertEqual(summary['records_emitted'], 1)
        self.assertEqual(self.detail_calls, 2)
        self.assertEqual(json.loads((changed / 'products_laptop.json').read_text(encoding='utf-8'))['price'], self.price)
        original = (changed / 'products_laptop.json').read_bytes()
        calls = self.listing_calls, self.detail_calls
        status, summary, _ = self.run_batch('changed')
        self.assertEqual(status, 0)
        self.assertTrue(summary['replay'])
        self.assertEqual(calls, (self.listing_calls, self.detail_calls))
        self.assertEqual(original, (changed / 'products_laptop.json').read_bytes())

    def test_refresh_specs_change_and_preserve_cached_enrichment(self):
        self.assertEqual(self.run_batch('baseline')[0], 0)
        self.clock += 3600
        self.detail = self.detail.replace('16Gb DDR5 5200', '32Gb DDR5 5200')
        status, summary, directory = self.run_batch('refresh')
        self.assertEqual(status, 0)
        self.assertEqual(summary['metrics']['refresh'], 1)
        self.assertEqual(summary['records_emitted'], 1)
        self.assertIn('32Gb', (directory / 'products_laptop.json').read_text(encoding='utf-8'))
        self.clock += 10
        self.assertEqual(self.run_batch('stable')[1]['records_emitted'], 0)
        with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
            row = ledger.db.execute('SELECT product FROM items').fetchone()
            self.assertTrue(json.loads(row[0])['sku'])

    def test_failure_before_marker_reuses_raw_without_advancing_state(self):
        original = StreamingWriter.finalize
        with patch.object(StreamingWriter, 'finalize', side_effect=RuntimeError('crash before marker')):
            self.assertEqual(self.run_batch('interrupted')[0], 1)
        with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
            self.assertEqual(ledger.db.execute('SELECT COUNT(*) FROM items').fetchone()[0], 0)
        calls = self.listing_calls, self.detail_calls
        with patch.object(StreamingWriter, 'finalize', original):
            status, summary, directory = self.run_batch('interrupted')
        self.assertEqual(status, 0)
        self.assertEqual(calls, (self.listing_calls, self.detail_calls))
        self.assertEqual(summary['records_emitted'], 1)
        self.assertTrue((directory / '_SUCCESS_laptop').exists())

    def test_crash_after_marker_recover_without_http(self):
        with patch.object(Ledger, 'commit', side_effect=RuntimeError('crash after marker')):
            status, _, directory = self.run_batch('interrupted')
        self.assertEqual(status, 1)
        self.assertTrue((directory / '_SUCCESS_laptop').exists())
        calls = self.listing_calls, self.detail_calls
        status, summary, _ = self.run_batch('interrupted')
        self.assertEqual(status, 0)
        self.assertTrue(summary['replay'])
        self.assertEqual(calls, (self.listing_calls, self.detail_calls))

    def test_empty_listing_and_invalid_detail_do_not_finalize_or_advance(self):
        self.listing = '<h1>Challenge page</h1>'
        status, _, directory = self.run_batch('empty')
        self.assertEqual(status, 1)
        self.assertFalse((directory / '_SUCCESS_laptop').exists())
        self.listing = (ROOT / 'tests/fixtures/listing.html').read_text(encoding='utf-8')
        self.detail = '<h1>Challenge page</h1>'
        status, _, directory = self.run_batch('invalid')
        self.assertEqual(status, 1)
        self.assertFalse((directory / '_SUCCESS_laptop').exists())

    def test_only_changed_product_fetches_and_emits_among_two_controls(self):
        fixture = self.listing
        for product_id in ('62493', '62494'):
            self.controls += fixture.replace('62492', product_id).replace(
                'laptop-hp-gaming-victus-15-fa2452tx-d44vlpa.html', 'control-' + product_id + '.html')
        status, summary, _ = self.run_batch('baseline-three', max_products=3)
        self.assertEqual(status, 0)
        self.assertEqual(summary['records_emitted'], 3)
        self.assertEqual(self.detail_calls, 3)
        self.clock += 10
        self.price = 28490000
        status, summary, directory = self.run_batch('one-changed', max_products=3)
        self.assertEqual(status, 0)
        self.assertEqual(summary['items_selected'], 3)
        self.assertEqual(summary['records_emitted'], 1)
        self.assertEqual(self.detail_calls, 4)
        row = json.loads((directory / 'products_laptop.json').read_text(encoding='utf-8'))
        self.assertEqual(row['item_id'], '62492')
        # The cap applies to examined items, even when the delta is empty.
        self.clock += 10
        status, summary, _ = self.run_batch('bounded-stable', max_products=1)
        self.assertEqual(status, 0)
        self.assertEqual(summary['items_selected'], 1)
        self.assertEqual(summary['records_emitted'], 0)
        with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
            self.assertEqual(ledger.db.execute('SELECT COUNT(*) FROM items').fetchone()[0], 3)

    def test_stable_refresh_emits_nothing_and_http_failure_keeps_baseline(self):
        self.assertEqual(self.run_batch('baseline')[0], 0)
        self.clock += 3600
        status, summary, _ = self.run_batch('refresh-stable')
        self.assertEqual(status, 0)
        self.assertEqual(summary['metrics']['refresh'], 1)
        self.assertEqual(summary['records_emitted'], 0)
        self.price = 28490000
        self.detail_error = RuntimeError('HTTP 429')
        status, _, directory = self.run_batch('blocked')
        self.assertEqual(status, 1)
        self.assertFalse((directory / '_SUCCESS_laptop').exists())
        with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
            row = ledger.db.execute('SELECT product FROM items').fetchone()
            self.assertEqual(json.loads(row[0])['price'], 26990000)
    def test_listing_detail_price_disagreement_does_not_advance_baseline(self):
        self.assertEqual(self.run_batch('baseline')[0], 0)
        self.listing = self.listing.replace('26.990.000', '28.490.000')
        status, _, directory = self.run_batch('disagree')
        self.assertEqual(status, 1)
        self.assertFalse((directory / '_SUCCESS_laptop').exists())
        with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
            self.assertEqual(json.loads(ledger.db.execute('SELECT product FROM items').fetchone()[0])['price'], 26990000)

    def test_changed_contract_or_corrupted_replay_fails_without_http(self):
        status, _, directory = self.run_batch('baseline')
        self.assertEqual(status, 0)
        calls = self.listing_calls, self.detail_calls
        self.assertEqual(self.run_batch('baseline', max_products=2)[0], 1)
        self.assertEqual(calls, (self.listing_calls, self.detail_calls))
        (directory / 'products_laptop.json').write_text('{}\n', encoding='utf-8')
        self.assertEqual(self.run_batch('baseline')[0], 1)
        self.assertEqual(calls, (self.listing_calls, self.detail_calls))

    def test_real_process_kill_before_and_after_marker_recovers(self):
        original_root = self.root
        for stage in ('before', 'after'):
            with self.subTest(stage=stage):
                self.root = original_root / stage
                self.root.mkdir()
                ready = self.root / 'ready'
                process = subprocess.Popen([sys.executable, '-B', str(Path(__file__).resolve()),
                                            '--crash-worker', str(self.root), stage], cwd=ROOT,
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                try:
                    deadline = time.monotonic() + 15
                    while not ready.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(0.05)
                    self.assertTrue(ready.exists(), 'Worker did not reach the intended crash boundary')
                    process.kill()
                    process.wait(timeout=5)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)
                directory = self.root / 'processed/ingest_date=2026-10-13/batch=hard-crash'
                self.assertEqual((directory / '_SUCCESS_laptop').exists(), stage == 'after')
                with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
                    self.assertEqual(ledger.db.execute('SELECT COUNT(*) FROM items').fetchone()[0], 0)
                status, summary, _ = self.run_batch('hard-crash')
                self.assertEqual(status, 0)
                self.assertEqual(summary['replay'], stage == 'after')
                self.assertEqual(self.listing_calls, 0)
                self.assertEqual(self.detail_calls, 0)
                with Ledger(self.root / 'ledger.sqlite3', self.root / 'processed') as ledger:
                    self.assertEqual(ledger.db.execute('SELECT COUNT(*) FROM items').fetchone()[0], 1)

    def test_new_ledger_rejects_foreign_raw_and_parse_only_before_requests(self):
        raw = self.root / 'data/raw/batch_date=2026-10-13/run_id=foreign/laptop/page-0001.html'
        raw.parent.mkdir(parents=True)
        raw.write_text(self.listing, encoding='utf-8')
        status, _, directory = self.run_batch('foreign')
        self.assertEqual(status, 1)
        self.assertFalse((directory / '_SUCCESS_laptop').exists())
        self.assertEqual((self.listing_calls, self.detail_calls), (0, 0))
        self.assertEqual(self.run_batch('offline-adoption', parse_only=True)[0], 1)
        self.assertEqual((self.listing_calls, self.detail_calls), (0, 0))


if __name__ == '__main__':
    if len(sys.argv) == 4 and sys.argv[1] == '--crash-worker':
        case = IncrementalPipelineTests()
        case.setUp()
        case.temp.cleanup()
        case.root = Path(sys.argv[2])
        def wait_for_kill(*args, **kwargs):
            (case.root / 'ready').write_text('ready', encoding='utf-8')
            time.sleep(30)
            raise RuntimeError('Expected parent to terminate worker')
        target = 'common.writer.StreamingWriter.finalize' if sys.argv[3] == 'before' else 'src.incremental_state.Ledger.commit'
        with patch(target, side_effect=wait_for_kill):
            case.run_batch('hard-crash')
    else:
        unittest.main()
