import json
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.browser import BrowserSession


class BrowserChunkTests(unittest.TestCase):
    def test_rendered_chunk_uses_observed_pagination_without_accumulation(self):
        for kind in ('cellphones', 'fptshop'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                requests = []
                ctx = types.SimpleNamespace(args=types.SimpleNamespace(delay_ms=0, parse_only=False))
                ctx.check = lambda *args: None
                def save(path, content):
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(content, encoding='utf-8')
                    return path
                ctx.save_raw = save
                endpoint = ('https://api.cellphones.com.vn/v2/graphql/query' if kind == 'cellphones'
                            else 'https://papi.fptshop.com.vn/gw/v1/public/fulltext-search-service/category')
                category = 'https://cellphones.com.vn/laptop.html' if kind == 'cellphones' else 'https://fptshop.com.vn/may-tinh-xach-tay'
                def card(number):
                    if kind == 'cellphones':
                        return f'<div class="product-item"><a href="/item-{number}"><h3>Item {number}</h3></a></div>'
                    return f'<a title="Item {number}" aria-label="Item {number}" href="/may-tinh-xach-tay/item-{number}">Item {number}</a>'
                payload = {'query': 'query GetProductsByCateId { products(page: 2, size: 20) { general { name } } }'} if kind == 'cellphones' else {'skipCount': 24, 'maxResultCount': 24}
                html = ('<html><body><div id="items">' + card(1) + '</div><img src="https://fixture.test/image.png">'
                        '<button onclick="load()">Xem thêm kết quả</button><script>async function load(){'
                        'const r=await fetch(' + json.dumps(endpoint) + ',{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify('
                        + json.dumps(payload) + ')}); const d=await r.json(); document.querySelector("#items").insertAdjacentHTML("beforeend",d.html);}'
                        '</script></body></html>')
                class FakeSiteBrowser(BrowserSession):
                    def new_page(self):
                        page = super().new_page()
                        def route(request_route):
                            request = request_route.request
                            requests.append(request.url)
                            if request.url == endpoint:
                                body = request.post_data_json
                                number = int(re.search(r'page:\s*(\d+)', body['query']).group(1)) if kind == 'cellphones' else body['skipCount'] // 24 + 1
                                payload = {'html': card(number), 'data': {'products': [{}]}} if kind == 'cellphones' else {'html': card(number), 'items': [{}]}
                                request_route.fulfill(content_type='application/json', body=json.dumps(payload))
                            else:
                                request_route.fulfill(content_type='text/html', body=html)
                        page.route(category, route)
                        page.route(endpoint, route)
                        return page
                with FakeSiteBrowser(ctx, recycle_every=1) as browser:
                    path = root / 'page3/laptop.html'
                    selectors = '.product-item' if kind == 'cellphones' else 'a[title][aria-label][href]'
                    browser.listing(category, 3, path, kind=kind, selectors=selectors, load_more='button')
                    content = path.read_text(encoding='utf-8')
                    self.assertIn('Item 3', content)
                    self.assertNotIn('Item 1', content)
                    self.assertEqual(len(browser.context.pages), 0)
                    old_context = browser.context
                    browser.detail(category, root / 'detail.html')
                    self.assertIsNot(browser.context, old_context)
                self.assertEqual(requests.count(endpoint), 1)
                self.assertNotIn('https://fixture.test/image.png', requests)
