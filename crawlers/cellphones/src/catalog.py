"""HTTP catalog using the public GetProductsByCateId contract observed 2026-10-16."""
import json
import re
from hashlib import sha256
from pathlib import Path
from urllib.parse import urljoin

import requests

from common.catalog import api_pages
from config.categories import CATEGORIES
from .http_pipeline import fetch_html, _url, _validate_detail
from .parser import parse_product_detail, _product_template
from .mapper import map_product


def category_id(html):
    # Nuxt serializes scalar arguments as JSON. Read only the required prefix;
    # never execute scripts or evaluate JavaScript from a website.
    script = re.search(r'window\.__NUXT__=(.*?)</script>', html, re.S)
    if not script:
        # New category pages carry JSON strings in Next.js Flight pushes.
        # Decode data only; never execute the script or accept unrelated IDs.
        decoder = json.JSONDecoder()
        identifiers = set()
        for match in re.finditer(r'self\.__next_f\.push\(\s*', html):
            try:
                packet, _ = decoder.raw_decode(html, match.end())
            except ValueError:
                continue
            if not isinstance(packet, list) or len(packet) != 2 or not isinstance(packet[1], str):
                continue
            for field in re.finditer(r'"pageData"\s*:\s*', packet[1]):
                try:
                    state, _ = decoder.raw_decode(packet[1], field.end())
                except ValueError:
                    continue
                if isinstance(state, dict) and state.get('type') == 'category':
                    value = state.get('category_id')
                    if type(value) is int and value > 0:
                        identifiers.add(value)
        if len(identifiers) != 1:
            raise ValueError('Missing or ambiguous category state')
        return identifiers.pop()
    text = script.group(1)
    signature = re.match(r'\(function\(([^)]+)\)', text)
    field = re.search(r'\b\w+\.category_id=(\w+);', text)
    if not signature or not field or '}(' not in text:
        raise ValueError('Nuxt category serialization changed')
    index = signature.group(1).split(',').index(field.group(1))
    raw, position, value = text[text.rfind('}(') + 2:], 0, None
    decoder = json.JSONDecoder()
    for _ in range(index + 1):
        value, position = decoder.raw_decode(raw, position)
        position += 1
    if type(value) is not int or value <= 0:
        raise ValueError('Invalid category ID')
    return value


def decode(data, *, previous_size=0):
    if data.get('errors'):
        raise ValueError('GraphQL listing errors')
    items = data['data']['products']
    if items is None:
        # Observed endpoint returns null beyond a short final chunk. A null
        # first/full page is ambiguous and must never certify an empty catalog.
        if not 0 < previous_size < 20:
            raise ValueError('Ambiguous null listing response')
        items = []
    return items, None


def parse_item(item, category):
    general, fields = item['general'], item['filterable']
    attributes, review = general.get('attributes') or {}, general.get('review') or {}
    product = _product_template(category)
    product.update(dict(product_id=general['product_id'], name=general['name'],
        sku=general.get('sku'), brand=general.get('manufacturer'),
        product_url=_url(urljoin('https://cellphones.com.vn/', general['url_path'])),
        price=fields.get('special_price') or fields.get('price'), original_price=fields.get('price'),
        specifications=attributes, stock_quantity=fields.get('stock'), rating=review.get('average_rating'),
        review_count=review.get('total_count'), description=attributes.get('short_description'),
        image_url=urljoin('https://cdn2.cellphones.com.vn/x/media/catalog/product/',
                          (fields.get('thumbnail') or '').lstrip('/')) if fields.get('thumbnail') else None))
    if not product['name']:
        raise ValueError('Listing API product has no name')
    return product


def run(ctx):
    args = ctx.args
    with requests.Session() as session:
        session.headers.update({'User-Agent':'Mozilla/5.0', 'Origin':'https://cellphones.com.vn'})
        def raw(url, path):
            if not path.exists():
                if args.parse_only:
                    raise FileNotFoundError(path)
                ctx.before_request()
                ctx.save_raw(path, fetch_html(url,session,timeout=args.timeout,max_retries=args.max_retries))
            return path.read_text(encoding='utf-8')
        bootstrap = raw(CATEGORIES[args.category]['url'], ctx.raw_dir / args.category / 'bootstrap.html')
        identifier = category_id(bootstrap)
        del bootstrap
        query = (Path(__file__).resolve().parents[1] / 'config/catalog_query.graphql').read_text(encoding='utf-8')
        query = re.sub(r'categories:\s*\["380"\]', f'categories: ["{identifier}"]', query, count=1)
        query = re.sub(r'filter_price:\s*\{[^}]+\}', '', query, count=1)
        def request(number):
            return ('https://api.cellphones.com.vn/v2/graphql/query',
                    {'query':re.sub(r'\bpage:\s*\d+',f'page: {number}',query,count=1),'variables':{}})
        previous_size = 0
        def decode_page(data):
            nonlocal previous_size
            items, total = decode(data,previous_size=previous_size)
            previous_size = len(items) if isinstance(items,list) else 0
            return items, total
        unique_count = 0
        for number, items in api_pages(ctx, session, request, decode_page):
            new = 0
            for item in items:
                ctx.items_seen += 1
                product = parse_item(item, args.category)
                url = product['product_url']
                if not ctx.queue.add('seen', str(product['product_id']), {}):
                    continue
                new += 1
                unique_count += 1
                if getattr(args, 'enrich_details', False) and not args.listing_only:
                    html = raw(url, ctx.raw_dir / 'details' / (sha256(url.encode()).hexdigest() + '.html'))
                    _validate_detail(html)
                    parse_product_detail(html, product)
                ctx.emit(map_product(product))
                ctx.check()
            if not new:
                raise ValueError('API repeated products without progress')
            ctx.finish_page(number)

        if ctx.catalog_end:
            # This API has no declared total. Count distinct listing identities,
            # not repeated rows, after verifying the terminal response.
            ctx.expected_catalog_count = unique_count
