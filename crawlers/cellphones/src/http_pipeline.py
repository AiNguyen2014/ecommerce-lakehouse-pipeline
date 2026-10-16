"""Opt-in HTTP for the verified SSR first page; existing parser/mapper unchanged."""
from hashlib import sha256
import json
import time
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup
import requests

from common.resources import ResourceLimitError
from config.categories import CATEGORIES
from .parser import parse_html, parse_product_detail
from .mapper import map_product


def _url(url):
    parsed = urlparse(url)
    if (parsed.scheme != 'https' or parsed.hostname not in ('cellphones.com.vn', 'www.cellphones.com.vn')
            or parsed.username or parsed.password or parsed.port not in (None, 443)):
        raise ValueError('HTTP adapter only accepts retailer HTTPS URLs')
    return url


def fetch_html(url, session, *, timeout=25, max_retries=0):
    _url(url)
    for attempt in range(max_retries + 1):
        try:
            current = url
            for redirects in range(6):
                with session.get(current, timeout=timeout, allow_redirects=False, stream=True) as response:
                    if response.status_code in (301, 302, 303, 307, 308):
                        current = _url(urljoin(current, response.headers.get('Location', '')))
                        continue
                    response.raise_for_status()
                    body = bytearray()
                    for chunk in response.iter_content(65536):
                        if len(body) + len(chunk) > 6 * 1024 * 1024:
                            raise ResourceLimitError('CellphoneS HTTP body exceeds 6 MiB')
                        body.extend(chunk)
                    return body.decode('utf-8')
            raise ValueError('Too many retailer redirects')
        except requests.RequestException as error:
            status = error.response.status_code if error.response is not None else None
            if attempt == max_retries or (status is not None and status < 500):
                raise
            time.sleep(2 ** attempt)


def _validate_detail(html):
    soup = BeautifulSoup(html, 'html.parser')
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            payload = json.loads(script.get_text())
            for item in payload if isinstance(payload, list) else [payload]:
                if isinstance(item, dict) and item.get('@type') == 'Product' and (item.get('name') or item.get('sku')):
                    return
        except (ValueError, TypeError):
            pass
    raise ValueError('Detail has no Product JSON-LD; refusing challenge/error page')


def run(ctx):
    args = ctx.args
    if args.start_page != 1 or args.end_page != 1:
        raise ValueError('CellphoneS HTTP supports only the verified first page')
    with requests.Session() as session:
        session.headers.update({'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36',
                                'Accept-Language': 'vi-VN,vi;q=0.9,en;q=0.8'})

        def raw(url, path):
            if not path.exists():
                if args.parse_only:
                    raise FileNotFoundError(path)
                ctx.before_request()
                ctx.save_raw(path, fetch_html(url, session, timeout=args.timeout, max_retries=args.max_retries))
            ctx.check()
            return path.read_text(encoding='utf-8')

        path = ctx.raw_dir / args.category / 'page-0001' / f'{args.category}.html'
        raw(CATEGORIES[args.category]['url'], path)
        records = parse_html(path)
        if not records:
            raise ValueError('No SSR products parsed; select browser explicitly if required')
        details = 0
        for product in records:
            ctx.items_seen += 1
            url = _url(product['product_url'])
            if not ctx.queue.add('seen', url, {}):
                continue
            if not args.listing_only and (args.max_details is None or details < args.max_details):
                detail = ctx.raw_dir / 'details' / (sha256(url.encode()).hexdigest() + '.html')
                html = raw(url, detail)
                _validate_detail(html)
                parse_product_detail(html, product)
                details += 1
            ctx.emit(map_product(product))
            ctx.check()
        ctx.finish_page(1)
