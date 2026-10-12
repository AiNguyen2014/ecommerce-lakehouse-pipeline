"""Explicit bounded live diagnostic; prints only public navigation URLs/counts."""
import json
import sys
from urllib.parse import urlparse
from playwright.sync_api import sync_playwright

with sync_playwright() as playwright:
    browser = playwright.chromium.launch(headless=True)
    try:
        page = browser.new_page()
        page.route('**/*', lambda route: route.abort() if route.request.resource_type in {'image', 'media', 'font'} else route.continue_())
        urls = []
        def capture(request):
            host = urlparse(request.url).hostname or ''
            if request.resource_type in {'xhr', 'fetch'} and (host == 'api.cellphones.com.vn' or host == 'fptshop.com.vn' or host.endswith('.fptshop.com.vn')):
                if '/v2/graphql/query' in request.url or 'fptshop' in host:
                    urls.append({'url': request.url, 'body': request.post_data})
        page.on('request', capture)
        page.goto(sys.argv[1], wait_until='domcontentloaded', timeout=30000)
        page.wait_for_timeout(2500)
        selector = "a.button__show-more-product, .cps-block-content_btn-showmore a, button:has-text('Xem thêm'), a:has-text('Xem thêm')"
        candidates = page.locator(selector)
        found = []
        for index in range(candidates.count()):
            button = candidates.nth(index)
            if button.is_visible():
                found.append({'tag': button.evaluate('(e) => e.tagName'), 'href': button.get_attribute('href'), 'text': button.inner_text()})
                if ('cellphones' in sys.argv[1] and len(found) == 1) or ('fptshop' in sys.argv[1] and 'kết quả' in found[-1]['text']):
                    before = len(urls)
                    found[-1]['products_before'] = page.locator('a[title][aria-label][href]').count()
                    button.click(timeout=5000)
                    page.wait_for_timeout(2000)
                    found[-1]['requests_after_click'] = urls[before:]
                    found[-1]['products_after'] = page.locator('a[title][aria-label][href]').count()
        print(json.dumps({'url': page.url, 'buttons': found, 'public_requests': urls[-10:]}, ensure_ascii=True))
    finally:
        browser.close()
