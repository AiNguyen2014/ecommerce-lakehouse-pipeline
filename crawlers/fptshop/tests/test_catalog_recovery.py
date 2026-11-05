"""Regression for a product listed by FPT whose detail URL returned HTTP 404."""
import copy
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent)]

from src import catalog
from common.queue import DiskQueue


class MissingDetailTests(unittest.TestCase):
    # The public listing response on 2026-10-20 contained this product, while
    # its detail URL returned 404. Keep catalog facts; never invent HTML facts.
    ITEM = {
        'code': '231788430624',
        'slug': 'may-tinh-xach-tay/thunderobot-aibook-14-air-r7-8745h',
        'name': 'Thunderobot Aibook 14 Air R7 8745H',
        'brand': {'code': '1410', 'name': 'Thunderobot'},
        'price': 23890000,
        'originalPrice': 23890000,
        'currentPrice': 22290000,
        'discountPercentage': 7,
        'totalInventory': 0,
        'image': {'src': 'https://cdn2.fptshop.com.vn/thunderobot.png'},
        'attributes': None,
    }

    def run_listing(self, root, item, detail):
        seen = set()
        def add(_queue, url, _payload):
            if url in seen:
                return False
            seen.add(url)
            return True
        ctx = SimpleNamespace(
            args=SimpleNamespace(category='laptops', parse_only=False,
                                 timeout=25, max_retries=0),
            raw_dir=root, queue=SimpleNamespace(add=add), items_seen=0,
            before_request=MagicMock(), check=MagicMock(),
            emit=MagicMock(), finish_page=MagicMock(), save_raw=MagicMock(),
        )
        with patch.object(catalog, 'catalog_pages', return_value=iter([(1, [item])]), create=True), \
             patch.object(catalog, 'fetch_html', side_effect=detail), \
             patch.object(catalog, 'parse_product_detail_page') as parser:
            catalog.run(ctx)
            parser.assert_not_called()
        return ctx

    def test_confirmed_404_preserves_valid_public_listing_record(self):
        response = requests.Response()
        response.status_code = 404
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.run_listing(Path(directory), copy.deepcopy(self.ITEM),
                                   requests.HTTPError('not found', response=response))
        record = ctx.emit.call_args.args[0]
        self.assertEqual(record['item_id'], '231788430624')
        self.assertEqual(record['product_name'], self.ITEM['name'])
        self.assertEqual(record['brand'], 'Thunderobot')
        self.assertEqual(record['price'], 22290000)
        self.assertEqual(record['original_price'], 23890000)
        self.assertEqual(record['stock_quantity'], 0)
        self.assertEqual(record['product_url'], catalog.product_url(self.ITEM))
        self.assertIsNone(record['description'])

    def test_listing_sku_belongs_to_the_observed_offer(self):
        item = copy.deepcopy(self.ITEM)
        item['skus'] = [{'sku': 'LOW', 'currentPrice': 22290000},
                        {'sku': 'HIGH', 'currentPrice': 25000000}]
        self.assertEqual(catalog.listing_product(item, 'laptops')['sku'], 'LOW')
        item['skus'][1]['currentPrice'] = 22290000
        self.assertIsNone(catalog.listing_product(item, 'laptops')['sku'])

    def test_server_error_is_not_treated_as_missing_detail(self):
        response = requests.Response()
        response.status_code = 503
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(requests.HTTPError):
                self.run_listing(Path(directory), self.ITEM,
                                 requests.HTTPError('unavailable', response=response))

    def test_404_cannot_publish_a_listing_without_identity(self):
        item = copy.deepcopy(self.ITEM)
        item.pop('code')
        response = requests.Response()
        response.status_code = 404
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises((ValueError, KeyError)):
                self.run_listing(Path(directory), item,
                                 requests.HTTPError('not found', response=response))

    def test_empty_success_body_is_not_treated_as_confirmed_404(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ValueError):
                self.run_listing(Path(directory), self.ITEM, [''])

    # 410 Gone is the same "permanently delisted" signal as 404 for a detail
    # URL: keep the public listing record, never invent HTML, never retry.
    def test_confirmed_410_preserves_valid_public_listing_record(self):
        response = requests.Response()
        response.status_code = 410
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.run_listing(Path(directory), copy.deepcopy(self.ITEM),
                                   requests.HTTPError('gone', response=response))
        record = ctx.emit.call_args.args[0]
        self.assertEqual(record['item_id'], '231788430624')
        self.assertEqual(record['price'], 22290000)
        self.assertIsNone(record['description'])

    def test_410_evidence_is_persisted(self):
        response = requests.Response()
        response.status_code = 410
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.run_listing(Path(directory), copy.deepcopy(self.ITEM),
                                   requests.HTTPError('gone', response=response))
        evidence = [json.loads(call.args[1]) for call in ctx.save_raw.call_args_list]
        self.assertIn({'url': catalog.product_url(self.ITEM), 'status': 410}, evidence)

    def test_503_still_raises(self):
        response = requests.Response()
        response.status_code = 503
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(requests.HTTPError):
                self.run_listing(Path(directory), self.ITEM,
                                 requests.HTTPError('unavailable', response=response))


class PricePartitionTests(unittest.TestCase):
    """The API enforces skipCount <= 1000 and maxResultCount <= 50.

    Its public JS sends price filters as {'muc-gia': ['LOW-HIGH']}.
    Read each bounded price partition in one response to avoid drifting ranks.
    """

    @contextmanager
    def context(self, root, *, parse_only=False, queue_name="queue.sqlite3"):
        def save_raw(path, content):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding='utf-8')
        with DiskQueue(root / queue_name) as queue:
            ctx = SimpleNamespace(
                args=SimpleNamespace(category='accessories', parse_only=parse_only,
                                     start_page=1, end_page=None, timeout=25,
                                     max_retries=0),
                raw_dir=root, queue=queue, before_request=MagicMock(), save_raw=save_raw,
                mark_catalog_end=MagicMock(), finish_page=MagicMock(),
                check=MagicMock(),
            )
            yield ctx

    def fake_api(self, products, *, declared_root=None):
        requests_seen = []
        def fetch(_ctx, _session, _url, body):
            requests_seen.append(body)
            self.assertLessEqual(body['maxResultCount'], 50)
            self.assertLessEqual(body['skipCount'], 1000)
            price_filter = body.get('filter', {}).get('muc-gia')
            selected = products
            if price_filter:
                low, high = map(int, price_filter[0].split('-'))
                selected = [p for p in products if low <= p['currentPrice'] <= high]
            total = len(selected)
            if not price_filter and declared_root is not None:
                total = declared_root
            offset = body['skipCount']
            return {
                'validSlug': True, 'totalCount': total,
                'items': selected[offset:offset + body['maxResultCount']],
                'filter': {'advancedFilter': [{
                    'type': 'price', 'key': 'muc-gia',
                    'min': min(p['currentPrice'] for p in products),
                    'max': max(p['currentPrice'] for p in products),
                    'items': [],
                }]},
            }
        return fetch, requests_seen

    def test_variant_prices_overlap_but_upc_coverage_is_verified_by_union(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}', currentPrice=i * 10)
                    for i in range(60)]
        products.append(dict(products[0], currentPrice=590))
        fetch, _ = self.fake_api(products, declared_root=60)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch):
                pages = list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            items = [item for _, page in pages for item in page]
            self.assertEqual(len(items), 60)
            self.assertEqual(len({item['code'] for item in items}), 60)
            self.assertEqual(next(item for item in items if item['code'] == '0')['currentPrice'], 0)
            self.assertEqual(ctx.expected_catalog_count, 60)
            ctx.mark_catalog_end.assert_called_once()

    def test_overlapping_variants_do_not_hide_a_missing_upc(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}', currentPrice=i * 10)
                    for i in range(60)]
        products.append(dict(products[0], currentPrice=590))
        fetch, _ = self.fake_api(products, declared_root=61)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch):
                with self.assertRaises(ValueError):
                    list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            ctx.mark_catalog_end.assert_not_called()

    def test_catalog_larger_than_offset_limit_is_partitioned_without_loss(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=i) for i in range(1200)]
        fetch, requests_seen = self.fake_api(products)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch, create=True):
                pages = list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
        rows = [item for _number, items in pages for item in items]
        self.assertEqual({p['code'] for p in rows}, {p['code'] for p in products})
        self.assertEqual(len(rows), 1200)
        self.assertTrue(any(body.get('filter') for body in requests_seen))
        self.assertEqual(ctx.expected_catalog_count, 1200)
        ctx.mark_catalog_end.assert_called_once()

    def test_duplicate_identity_cannot_count_as_complete_partition(self):
        products = [dict(code='one', slug='phu-kien/one', currentPrice=5)] * 2
        fetch, _ = self.fake_api(products)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch, create=True):
                with self.assertRaises(ValueError):
                    list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            ctx.mark_catalog_end.assert_not_called()

    def test_changed_partition_total_cannot_create_completion_evidence(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=i) for i in range(59)]
        fetch, _ = self.fake_api(products, declared_root=60)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch, create=True):
                with self.assertRaises(ValueError):
                    list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            ctx.mark_catalog_end.assert_not_called()

    def test_parse_only_replays_partition_cache_with_fresh_identity_queue(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=i) for i in range(63)]
        fetch, _ = self.fake_api(products)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.context(root) as ctx:
                with patch.object(catalog, 'fetch_json', side_effect=fetch, create=True):
                    original = list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            with self.context(root, parse_only=True, queue_name='replay.sqlite3') as replay:
                with patch.object(catalog, 'fetch_json', create=True) as network:
                    cached = list(catalog.catalog_pages(replay, MagicMock(), 'phu-kien'))
                    network.assert_not_called()
                self.assertEqual(cached, original)
                replay.mark_catalog_end.assert_called_once()

    def test_single_price_bucket_uses_bounded_pages_without_losing_products(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=100) for i in range(75)]
        fetch, calls = self.fake_api(products)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch, create=True):
                pages = list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            self.assertEqual(sum(len(items) for _, items in pages), 75)
            self.assertTrue(any(body['skipCount'] > 0 for body in calls))
            self.assertEqual(ctx.expected_catalog_count, 75)

    def test_equal_price_ranking_overlap_is_recovered_only_when_all_upcs_are_observed(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}', currentPrice=100)
                    for i in range(75)]
        fetch, calls = self.fake_api(products)
        def unstable_pages(*args):
            data = fetch(*args)
            body = args[-1]
            if body.get('filter') and body['skipCount'] and body['sortMethod'] == 'gia-cao-dan':
                data['items'] = products[:len(data['items'])]
            return data
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=unstable_pages):
                pages = list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            self.assertEqual(len({item['code'] for _, items in pages for item in items}), 75)
            self.assertTrue(any(body['sortMethod'] != 'gia-cao-dan' for body in calls))
            self.assertEqual(ctx.expected_catalog_count, 75)
            ctx.mark_catalog_end.assert_called_once()

    def test_single_price_pagination_rejects_duplicate_identity(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=100) for i in range(75)]
        products[-1] = products[0].copy()
        fetch, _ = self.fake_api(products)
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=fetch, create=True):
                with self.assertRaises(ValueError):
                    list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            ctx.mark_catalog_end.assert_not_called()

    def test_single_price_pagination_rejects_changed_total(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=100) for i in range(75)]
        fetch, _ = self.fake_api(products)
        def changing_total(*args):
            response = fetch(*args)
            if args[-1]['skipCount']:
                response['totalCount'] = 76
            return response
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=changing_total, create=True):
                with self.assertRaises(ValueError):
                    list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            ctx.mark_catalog_end.assert_not_called()

    def test_empty_price_interval_can_have_false_valid_slug_after_valid_root(self):
        products = [dict(code=str(i), slug=f'phu-kien/product-{i}',
                         currentPrice=100 if i < 55 else 200) for i in range(60)]
        fetch, calls = self.fake_api(products)
        def empty_interval(*args):
            response = fetch(*args)
            if not response['items']:
                response['validSlug'] = False
            return response
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', side_effect=empty_interval, create=True):
                pages = list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            self.assertEqual(sum(len(items) for _, items in pages), 60)
            self.assertTrue(any(body.get('filter') for body in calls))
            ctx.mark_catalog_end.assert_called_once()

    def test_false_valid_slug_root_cannot_be_treated_as_empty_interval(self):
        response = {'validSlug': False, 'items': [], 'totalCount': 0}
        with tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
            with patch.object(catalog, 'fetch_json', return_value=response, create=True):
                with self.assertRaises(ValueError):
                    list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
            ctx.mark_catalog_end.assert_not_called()

    def test_empty_and_malformed_nonempty_catalogs_never_mark_complete(self):
        for response in (
            {'validSlug': True, 'items': [], 'totalCount': 2},
            {'validSlug': True, 'items': None, 'totalCount': 2},
            {'validSlug': True, 'items': [], 'totalCount': -1},
            {'validSlug': True, 'items': [], 'totalCount': True},
            {'validSlug': True, 'items': [], 'totalCount': '2'},
        ):
            with self.subTest(response=response), tempfile.TemporaryDirectory() as directory, self.context(Path(directory)) as ctx:
                with patch.object(catalog, 'fetch_json', return_value=response, create=True):
                    with self.assertRaises(ValueError):
                        list(catalog.catalog_pages(ctx, MagicMock(), 'phu-kien'))
                ctx.mark_catalog_end.assert_not_called()


if __name__ == '__main__':
    unittest.main()
