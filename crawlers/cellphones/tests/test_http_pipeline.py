"""HTTP SSR adapter preserves existing parsing, cap semantics and raw retry cache."""
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent))
from src.http_pipeline import run, fetch_html
from common.runtime import RunContext
from common.writer import StreamingWriter
from common.queue import DiskQueue


class HttpPipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.args = SimpleNamespace(category='laptop', batch_date='2026-10-13', run_id='test',
                                    start_page=1, end_page=1, max_details=1, listing_only=False,
                                    parse_only=False, timeout=25, max_retries=0, delay_ms=0, min_free_disk_gb=0)
        self.guard = SimpleNamespace(check=lambda **kwargs: None)
        self.html = ''.join(f'<div class="product-item"><a href="https://cellphones.com.vn/item-{i}.html">'
                            f'<h3>Laptop {i}</h3><p class="product__price--show">10.000.000</p></a></div>' for i in range(2))
        self.detail = '<script type="application/ld+json">'+json.dumps({'@type':'Product','name':'Laptop 0','sku':'sku0','offers':{'price':10000000}})+'</script>'

    def test_listing_and_detail_cap_preserve_listing_rows_and_cache(self):
        with StreamingWriter(self.root / 'output', 'laptop') as writer, DiskQueue(self.root / 'queue.sqlite3') as queue:
            ctx = RunContext('cellphones', self.args, self.root, writer, queue, self.guard)
            with patch('src.http_pipeline.fetch_html', side_effect=[self.html, self.detail]) as fetch:
                run(ctx)
                self.assertEqual(fetch.call_count, 2)
            writer.flush()
            self.assertEqual(writer.count, 2)
            data = [json.loads(x) for x in writer.temp_json.read_text().splitlines()]
            self.assertEqual(data[0]['sku'], 'sku0')
            self.assertEqual(data[0]['category'], 'laptop')
        # A fresh attempt reads owned raw and performs no network request.
        with StreamingWriter(self.root / 'retry', 'laptop') as writer, DiskQueue(self.root / 'retry.sqlite3') as queue:
            ctx = RunContext('cellphones', self.args, self.root, writer, queue, self.guard)
            with patch('src.http_pipeline.fetch_html') as fetch:
                run(ctx)
                fetch.assert_not_called()
            self.assertEqual(writer.count, 2)

    def test_invalid_range_empty_listing_and_challenge_detail_fail(self):
        for case in ('range', 'empty', 'detail'):
            with self.subTest(case=case):
                self.args.run_id = case
                self.args.end_page = 2 if case == 'range' else 1
                with StreamingWriter(self.root / case, 'laptop') as writer, DiskQueue(self.root / (case+'.sqlite3')) as queue:
                    ctx = RunContext('cellphones', self.args, self.root, writer, queue, self.guard)
                    with patch('src.http_pipeline.fetch_html', side_effect=['<h1>Challenge</h1>'] if case=='empty' else [self.html,'<h1>Challenge</h1>']):
                        with self.assertRaises(ValueError): run(ctx)

    def test_external_url_rejected_before_request(self):
        with patch('src.http_pipeline.requests.Session.get') as get:
            with self.assertRaises(ValueError): fetch_html('https://example.com/product', SimpleNamespace())
            get.assert_not_called()
