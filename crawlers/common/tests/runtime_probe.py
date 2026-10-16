"""Offline subprocess integration: real pipeline/mapper/writer, fake website boundaries."""
import importlib
import json
import logging
import os
import sys
import tempfile
import types
from pathlib import Path
from unittest.mock import patch

source = sys.argv[1]
source_root = Path.cwd()
calls = []
detail_html = '<script type="application/ld+json">' + json.dumps({
    '@type': 'Product', 'name': 'Laptop', 'sku': 'fixture-1',
    'offers': {'price': '10000000', 'priceCurrency': 'VND'}
}) + '</script>'


class FakeBrowser:
    def __init__(self, ctx):
        self.ctx = ctx

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def recycle(self):
        pass

    def listing(self, url, number, path, **kwargs):
        if number != 1:
            return None
        calls.append(['listing', self.ctx.args.category, url])
        html = ('<div class="product-item"><a class="product__link" href="/fixture.html">'
                '<h3 class="product__name">Laptop</h3></a><p class="price">10000000</p></div>') if source == 'cellphones' else (
                '<a title="Laptop" aria-label="Laptop" href="/may-tinh-xach-tay/fixture">Laptop</a>')
        return self.ctx.save_raw(path, html)

    def detail(self, url, path):
        return self.ctx.save_raw(path, detail_html)


sys.path.insert(0, str(source_root.parent))
from common import browser
browser.BrowserSession = FakeBrowser
patches = []
if source in {'hoanghamobile', 'phucanh', 'thuancomputer'}:
    fixture = (source_root / 'tests/fixtures/listing.html').read_text(encoding='utf-8')
    detail = (source_root / 'tests/fixtures/detail.html').read_text(encoding='utf-8')
    def fetch(url, *args, **kwargs):
        from config.categories import CATEGORIES
        if source == 'phucanh' and os.getenv('PROBE_SCENARIO') == 'api_range':
            if '/ajax/get_json.php' in url:
                self_page = int(url.rsplit('page=', 1)[-1])
                calls.append(['api_listing', self_page])
                return (source_root / 'tests/fixtures/api.json').read_text(encoding='utf-8')
            if url == CATEGORIES['computer_components']['url']:
                return "<script>const CATEGORY_ID = '6';</script>"
        if url == CATEGORIES['laptop']['url']:
            calls.append(['listing', 'laptop', url])
            return fixture
        return detail
    patches.append(patch('src.crawler.fetch_html', side_effect=fetch))
elif source == 'fptshop':
    patches.append(patch('src.crawler.fetch_html', return_value=detail_html))
elif source == 'phongvu':
    class Crawler:
        def __init__(self):
            self.session = types.SimpleNamespace(close=lambda: None)

        def fetch_page(self, url):
            calls.append(['listing', 'laptop', url])
            data = {'props': {'pageProps': {'serverProducts': [
                {'sku': 'fixture-1', 'name': 'Laptop', 'link': {'as': {'pathname': '/fixture.html'}}}
            ]}}}
            return '<script id="__NEXT_DATA__" type="application/json">' + json.dumps(data) + '</script>'
    patches.append(patch('src.crawler.PhongVuCrawler', Crawler))
elif source == 'ebay':
    package = types.ModuleType('crawler')
    package.__path__ = [str(source_root / 'crawler')]
    sys.modules['crawler'] = package
    auth = types.ModuleType('crawler.auth')
    auth.TokenManager = lambda: None
    sys.modules['crawler.auth'] = auth
    client_module = types.ModuleType('crawler.ebay_client')
    class Client:
        def __init__(self, token, limiter, **kwargs):
            self.limiter = limiter

        def request(self, path, marketplace, params=None):
            self.limiter.reserve()
            if 'search' in path:
                calls.append(['listing', marketplace, params['q'], params['offset']])
                return {'itemSummaries': [{'itemId': 'fixture-1'}], 'next': 'more'}
            return {'itemId': 'fixture-1', 'title': 'Laptop', 'price': {'value': '100', 'currency': 'USD'}}
    client_module.EbayClient = Client
    sys.modules['crawler.ebay_client'] = client_module

for active in patches:
    active.start()
entry = importlib.import_module('src.main' if source != 'ebay' else 'main')
with tempfile.TemporaryDirectory() as directory:
    scratch = Path(directory)
    entry.PROJECT_ROOT = scratch
    keys = ['ebay_us__computer__laptop', 'ebay_gb__storage__ssd'] if source == 'ebay' else ['laptops' if source == 'fptshop' else 'laptop']
    if source == 'phucanh' and os.getenv('PROBE_SCENARIO') == 'api_range':
        keys = ['computer_components']
    for index, key in enumerate(keys):
        sys.argv = ['probe', '--category', key, '--batch-id', f'20261010T01020{index}',
                    '--max-pages', '1', '--min-free-disk-gb', '0', '--data-root', str(scratch / 'data')]
        if source != 'phongvu':
            sys.argv += ['--delay-ms', '0']
        if source == 'phucanh' and os.getenv('PROBE_SCENARIO') == 'api_range':
            sys.argv += ['--start-page', '2', '--end-page', '2', '--listing-only']
        assert entry.main() == 0
        output = next((scratch / 'data/processed').rglob(f'products_{key}.json'))
        rows = [json.loads(line) for line in output.read_text(encoding='utf-8').splitlines()]
        assert rows and all(len(row) == 22 and row['source'] == source for row in rows)
        assert all(row['product_name'] for row in rows)
        if source == 'phucanh' and os.getenv('PROBE_SCENARIO') == 'api_range':
            assert rows[0]['price'] == 2790000
            assert rows[0]['stock_quantity'] == 10
        assert (output.parent / f'_SUCCESS_{key}').exists()
    if source == 'ebay':
        from crawler.rate_limiter import DailyBudgetExhausted, DailyRateLimiter
        limiter = DailyRateLimiter(scratch / 'state/ebay.sqlite3', daily_limit=5, safety_margin=1)
        assert limiter.calls_used() == 4
        try:
            limiter.reserve()
        except DailyBudgetExhausted:
            pass
        else:
            raise AssertionError('Quota failed to stop')
        assert limiter.calls_used() == 4
        from crawler.state_store import ItemStateStore
        assert ItemStateStore(scratch / 'state/ebay.sqlite3').get('EBAY_US', 'fixture-1') is None
    logging.shutdown()
for active in patches:
    active.stop()
print(json.dumps(calls))
