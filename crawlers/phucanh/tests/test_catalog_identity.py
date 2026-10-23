"""Regressions reduced from the 2026-10-20 public API responses."""
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent)]

from common.queue import DiskQueue
from src.pipeline import api_pages, run
from src.parser import parse_api_products
from src.product_detail_crawler import detail_path


class CatalogIdentityTests(unittest.TestCase):
    def context(self, directory):
        ctx = types.SimpleNamespace(
            args=types.SimpleNamespace(start_page=1, end_page=None, category='laptop',
                until_end=True, parse_only=False, timeout=25, max_retries=0,
                delay_ms=0, max_products=0, listing_only=True),
            raw_dir=Path(directory), items_seen=0, writer=types.SimpleNamespace(count=0))
        ctx.check = lambda: None
        ctx.finish_page = lambda number: None
        ctx.mark_catalog_end = lambda reason: None
        def save(path, body):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body, encoding='utf-8')
        ctx.save_raw = save
        return ctx

    def test_distinct_laptop_ids_sharing_url_are_not_lost(self):
        # The actual T-Book i5 and i7 cards had separate IDs and one URL.
        products = parse_api_products({'list': [
            {'id': '64822', 'productName': 'T-Book i5',
             'productUrl': '/laptop-thunderobot-t-book-15n.html'},
            {'id': '64821', 'productName': 'T-Book i7',
             'productUrl': '/laptop-thunderobot-t-book-15n.html'},
        ]}, 'laptop')
        with tempfile.TemporaryDirectory() as directory, DiskQueue(Path(directory)/'queue.db') as queue:
            ctx = self.context(directory)
            ctx.queue = queue
            emitted = []
            ctx.emit = emitted.append
            with patch('src.pipeline.fetch_html', return_value="const CATEGORY_ID = '228';"), \
                    patch('src.pipeline.api_pages', return_value=iter([(1, products)])):
                run(ctx)
        self.assertEqual({item['item_id'] for item in emitted}, {'64822', '64821'})

    def test_repeated_api_rows_count_as_one_identity(self):
        # The API total counts repeated cards; catalog coverage counts products.
        item = {'id': '64822', 'productName': 'T-Book i5',
                'productUrl': '/laptop-thunderobot-t-book-15n.html'}
        with tempfile.TemporaryDirectory() as directory, DiskQueue(Path(directory)/'queue.db') as queue:
            ctx = self.context(directory)
            ctx.queue = queue
            with patch('src.pipeline.fetch_html', return_value=json.dumps({'total': 2, 'list': [item, item]})):
                pages = list(api_pages(ctx, None, "const CATEGORY_ID = '228';", {}))
            self.assertEqual(ctx.expected_catalog_count, 1)
            self.assertEqual(len(pages), 1)

    def test_shared_detail_does_not_overwrite_api_variant(self):
        product = parse_api_products({'list': [{
            'id': '64822', 'productName': 'T-Book i5', 'productSKU': 'I5',
            'price': '17990000', 'marketPrice': '18990000',
            'productUrl': '/laptop-thunderobot-t-book-15n.html'}]}, 'laptop')[0]
        # The shared page describes i7, although the API card is the i5 model.
        html = '<h1>T-Book i7</h1><script type="application/ld+json">'
        html += json.dumps({'@type': 'Product', 'name': 'T-Book i7', 'sku': 'I7',
                            'description': 'Intel i7 variant only',
                            'offers': {'price': '20590000'}}) + '</script>'
        with tempfile.TemporaryDirectory() as directory, DiskQueue(Path(directory)/'queue.db') as queue:
            ctx = self.context(directory)
            ctx.args.listing_only = False
            ctx.queue = queue
            ctx.save_raw(detail_path(product['product_url'], directory), html)
            emitted = []
            ctx.emit = emitted.append
            with patch('src.pipeline.fetch_html', return_value="const CATEGORY_ID = '228';"), \
                    patch('src.pipeline.api_pages', return_value=iter([(1, [product])])):
                run(ctx)
        self.assertEqual(emitted[0]['item_id'], '64822')
        self.assertEqual(emitted[0]['sku'], 'I5')
        self.assertEqual(emitted[0]['product_name'], 'T-Book i5')
        self.assertEqual(emitted[0]['price'], 17990000)
        self.assertEqual(emitted[0]['original_price'], 18990000)
        self.assertIsNone(emitted[0]['description'])


if __name__ == '__main__':
    unittest.main()
