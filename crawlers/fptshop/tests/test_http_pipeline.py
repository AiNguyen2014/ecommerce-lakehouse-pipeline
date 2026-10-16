"""Explicit HTTP selection bypasses browser despite the legacy environment flag."""
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent))
from src.pipeline import run
from common.runtime import RunContext
from common.queue import DiskQueue
from common.writer import StreamingWriter


class HttpSelectionTests(unittest.TestCase):
    def test_http_setting_overrides_browser_environment_and_honors_request_options(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            args = SimpleNamespace(category='laptops', batch_date='2026-10-13', run_id='test', start_page=1,
                                   end_page=1, max_products=1, parse_only=False, listing_transport='http',
                                   timeout=25, max_retries=0, delay_ms=0, min_free_disk_gb=0)
            guard = SimpleNamespace(check=lambda **kwargs: None)
            product = {'category': 'laptops', 'sku': 'test', 'product_name': 'Laptop', 'price': 100,
                       'product_url': 'https://fptshop.com.vn/item'}
            with StreamingWriter(root / 'output', 'laptops') as writer, DiskQueue(root / 'queue.sqlite3') as queue:
                ctx = RunContext('fptshop', args, root, writer, queue, guard)
                with patch.dict('os.environ', {'USE_BROWSER_LOAD_MORE': '1'}), \
                     patch('src.pipeline.BrowserSession') as browser, \
                     patch('src.pipeline.fetch_html', side_effect=['listing', 'detail']) as fetch, \
                     patch('src.pipeline.extract_product_links', return_value=[product['product_url']]), \
                     patch('src.pipeline.extract_next_page_urls', return_value=[]), \
                     patch('src.pipeline.parse_product_detail_page', return_value=product):
                    run(ctx)
                    browser.return_value.__enter__.return_value.listing.assert_not_called()
                    self.assertEqual(fetch.call_count, 2)
                    self.assertTrue(all(c.kwargs['timeout']==25 and c.kwargs['max_retries']==0 for c in fetch.call_args_list))
                self.assertEqual(writer.count, 1)
