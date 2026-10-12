"""One lazy browser, one page at a time, bounded DOM for observed load-more APIs.

Each numbered listing reopens the category and loads ONLY the requested next
chunk. The site's own rendering and existing HTML parsers remain authoritative.
"""
import json
import re
import time
import random
from urllib.parse import urlparse


class BrowserSession:
    def __init__(self, ctx, *, recycle_every=50):
        self.ctx = ctx
        self.recycle_every = recycle_every
        self.visits = 0
        self.playwright = self.browser = self.context = self.page = None

    def __enter__(self):
        return self

    def recycle(self):
        if self.context is not None:
            self.context.close()
            self.context = self.page = None

    def new_page(self):
        if self.browser is None:
            from playwright.sync_api import sync_playwright
            self.playwright = sync_playwright().start()
            self.browser = self.playwright.chromium.launch(headless=True)
        if self.visits and self.visits % self.recycle_every == 0:
            self.recycle()
        if self.context is None:
            self.context = self.browser.new_context(locale='vi-VN')
            self.context.route('**/*', lambda route: route.abort()
                               if route.request.resource_type in {'image', 'media', 'font'} else route.continue_())
        self.page = self.context.new_page()
        self.visits += 1
        return self.page

    def check(self):
        self.ctx.check(self.recycle)

    def goto(self, page, url, *, delay_ms=None):
        for attempt in range(4):
            try:
                response = page.goto(url, wait_until='domcontentloaded', timeout=30000)
                if response is not None and response.status >= 400:
                    raise RuntimeError(f'Site returned HTTP {response.status}')
                delay = getattr(self.ctx.args, 'delay_ms', 1000) if delay_ms is None else delay_ms
                page.wait_for_timeout(random.uniform(0.9, 1.1) * delay)
                self.check()
                return
            except Exception:
                if attempt == 3 or page.is_closed():
                    raise
                page.wait_for_timeout(1000 * 2 ** attempt)
                self.check()

    def detail(self, url, path):
        if path.exists():
            return path
        if getattr(self.ctx.args, 'parse_only', False):
            raise FileNotFoundError(f'Missing cached detail: {path}')
        page = self.new_page()
        try:
            self.goto(page, url)
            self.ctx.save_raw(path, page.content())
            self.check()
            return path
        finally:
            if not page.is_closed():
                page.close()
            self.page = None

    def listing(self, url, number, path, *, kind, selectors, load_more):
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
        if path.exists():
            return path
        if getattr(self.ctx.args, 'parse_only', False):
            raise FileNotFoundError(f'Missing cached listing: {path}')
        page = self.new_page()
        armed = changed = received = False
        empty_chunk = False

        def matches(request):
            if kind == 'cellphones':
                return urlparse(request.url).hostname == 'api.cellphones.com.vn' and '/v2/graphql/query' in request.url
            return urlparse(request.url).hostname == 'papi.fptshop.com.vn' and request.url.endswith('/fulltext-search-service/category')

        def paginate(route):
            nonlocal changed
            request = route.request
            if request.resource_type in {'image', 'media', 'font'}:
                route.abort()
                return
            if not armed or not matches(request):
                route.fallback()
                return
            payload = request.post_data_json
            if kind == 'cellphones':
                query = payload.get('query', '')
                if 'GetProductsByCateId' not in query:
                    route.fallback()
                    return
                query, replacements = re.subn(r'\bpage\s*:\s*\d+', f'page: {number}', query, count=1)
                if replacements != 1:
                    raise RuntimeError('CellphoneS pagination query changed; refusing guessed navigation')
                payload['query'] = query
            else:
                if not isinstance(payload.get('maxResultCount'), int) or payload['maxResultCount'] < 1:
                    raise RuntimeError('FPT pagination contract changed')
                payload['skipCount'] = (number - 1) * payload['maxResultCount']
            changed = True
            route.fallback(post_data=json.dumps(payload))

        def save_response(response):
            nonlocal received, empty_chunk
            if armed and changed and matches(response.request):
                if kind == 'cellphones' and 'GetProductsByCateId' not in (response.request.post_data or ''):
                    return
                if response.status >= 400:
                    raise RuntimeError(f'Listing API returned HTTP {response.status}')
                text = response.text()
                self.ctx.save_raw(path.with_name(f'{path.stem}-api.json'), text)
                payload = json.loads(text)
                items = payload.get('data', {}).get('products') if kind == 'cellphones' else payload.get('items')
                if not isinstance(items, list):
                    raise RuntimeError('Observed listing API response shape changed')
                empty_chunk = not items
                received = True

        page.route('**/*', paginate)
        page.on('response', save_response)
        try:
            # FPT's first chunk is already server-rendered; hydration is needed
            # only when invoking load-more. Avoid retaining an idle renderer.
            self.goto(page, url, delay_ms=0 if kind == 'fptshop' and number == 1 else None)
            if number == 1:
                self.ctx.save_raw(path, page.content())
                return path
            roots_script = '''(els, selector) => els.filter(e => !e.parentElement.closest(selector))'''
            page.locator(selectors).evaluate_all(
                roots_script + ".forEach(e => e.setAttribute('data-crawler-old', '1'))", selectors)
            previous = page.locator(selectors).count()
            buttons = page.locator(load_more)
            button = next((buttons.nth(index) for index in range(buttons.count())
                           if buttons.nth(index).is_visible() and buttons.nth(index).is_enabled()), None)
            if button is None:
                return None
            armed = True
            button.click(timeout=5000)
            deadline = time.monotonic() + 15
            while not (changed and received) and time.monotonic() < deadline:
                page.wait_for_timeout(100)
                self.check()
            if not changed or not received:
                raise RuntimeError('Observed pagination API was not used; refusing incorrect page range')
            if empty_chunk:
                return None
            try:
                page.wait_for_function('(s) => document.querySelectorAll(s.selector).length > s.before',
                                       arg={'selector': selectors, 'before': previous}, timeout=15000)
            except PlaywrightTimeoutError as error:
                raise RuntimeError('Listing API returned items but the DOM did not render them') from error
            fragment = page.locator(selectors).evaluate_all(
                roots_script + ".filter(e => !e.hasAttribute('data-crawler-old')).map(e => e.outerHTML).join('\\n')", selectors)
            self.ctx.save_raw(path, fragment)
            self.check()
            return path
        finally:
            if not page.is_closed():
                page.close()
            self.page = None

    def __exit__(self, *exc):
        try:
            self.recycle()
        finally:
            try:
                if self.browser is not None:
                    self.browser.close()
            finally:
                if self.playwright is not None:
                    self.playwright.stop()
