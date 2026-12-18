"""Phong Vu public discovery contract observed in its frontend on 2026-10-16."""
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup

from common.catalog import api_pages
from common.category_aliases import canonical_category
from config.categories import CATEGORIES
from .mapper import map_product
from .crawler import PhongVuCrawler
from hashlib import sha256


def decode(data):
    if data.get('code') != 200:
        raise ValueError('Phong Vu discovery API did not return success')
    payload = data['data']
    return payload['products'], payload['total']


def parse_item(item, category):
    canonical = item['canonical']
    if not canonical or any(c in canonical for c in '/?#:'):
        raise ValueError('Unexpected Phong Vu canonical product path')
    return dict(category=canonical_category(category),
                product_id=item['sku'], sku=item['sku'], name=item['name'],
                # productId is an internal linkage key, not a technical
                # specification; detail enrichment may replace this field.
                specifications={},
                brand=item.get('brandName'), product_url='https://phongvu.vn/' + canonical,
                price=int(item['latestPrice']) if item.get('latestPrice') is not None else None,
                original_price=int(item['supplierRetailPrice']) if item.get('supplierRetailPrice') is not None else None,
                discount_percent=item.get('discountPercent'), stock_quantity=item.get('totalAvailable'),
                description=item.get('shortDescription'), rating=item.get('averageRating'),
                is_pre_order=item.get('isPreOrder', False), image_url=item.get('imageUrl'))


def enrich_detail(product, html):
    """Extract Phong Vu detail data from current Next.js payload or HTML tabs."""
    soup = BeautifulSoup(html, 'html.parser')
    next_data = soup.select_one('#__NEXT_DATA__')
    if next_data:
        try:
            import json
            payload = json.loads(next_data.get_text())
            server_product = payload.get('props', {}).get('pageProps', {}).get('serverProduct', {})
            # Current pages nest the detail payload under serverProduct.product;
            # older pages exposed it directly under serverProduct.
            detail = (server_product.get('product') or {}).get('productDetail') or server_product.get('productDetail') or {}
            description_html = detail.get('description') or detail.get('shortDescription')
            groups = detail.get('attributeGroups') or []
            if description_html:
                product['description'] = BeautifulSoup(str(description_html), 'html.parser').get_text(' ', strip=True)
            specs = {}
            for group in groups:
                if isinstance(group, dict) and group.get('name') and group.get('value'):
                    specs[group['name']] = BeautifulSoup(str(group['value']), 'html.parser').get_text(' ', strip=True)
            if specs:
                product['specifications'] = specs
            if product.get('description') or specs:
                return product
        except (ValueError, TypeError, AttributeError):
            pass
    root = soup.select_one('#desktop-product-description')
    if not root:
        return product
    specs = {}
    # Read every rendered/hidden row; the Xem thêm button only changes CSS
    # visibility and must never control extraction.
    for row in root.select('.css-9zbh2u, div[direction="row"]'):
        key_node = row.select_one('.css-1kkiml9, div[width="132"]')
        value_node = row.select_one('.css-prnj7r, div[style*="flex"]')
        if key_node and value_node:
            key = key_node.get_text(' ', strip=True)
            value = value_node.get_text(' ', strip=True)
            if key and value:
                specs[key] = value
    detail = root.select_one('.ck-content, div[class*="ck-content"]')
    if detail:
        copy = BeautifulSoup(str(detail), 'html.parser')
        for node in copy.select('script, style, svg, img, table'):
            node.decompose()
        description = copy.get_text(' ', strip=True)
        if description:
            product['description'] = description
    if specs:
        product['specifications'] = specs
    return product


def run(ctx):
    args = ctx.args
    slug = urlparse(CATEGORIES[args.category]['url']).path
    def request(number):
        return ('https://discovery.tekoapis.com/api/v2/search-skus-v2',
                {'terminalId':4,'smartActivationClientAppId':'be49a8bb-12dd-4f77-b6f5-6f6c845e3f2e',
                 'isNewVisitorOnly':True,'page':number,'pageSize':40,'slug':slug,'filter':{},
                 'sorting':{'sort':'SORT_BY_CREATED_AT','order':'ORDER_BY_DESCENDING'},
                 'returnFilterable':[],'isNeedFeaturedProducts':True})
    with requests.Session() as session:
        session.headers.update({'User-Agent':'Mozilla/5.0', 'Origin':'https://phongvu.vn'})
        for number, items in api_pages(ctx, session, request, decode):
            new = 0
            for item in items:
                ctx.items_seen += 1
                product = parse_item(item, args.category)
                if ctx.queue.add('seen',str(product['sku']),{}):
                    new += 1
                    url = product.get('product_url')
                    if url:
                        detail_path = ctx.raw_dir / 'details' / (sha256(url.encode()).hexdigest() + '.html')
                        detail_html = detail_path.read_text(encoding='utf-8') if detail_path.exists() else None
                        if detail_html is None:
                            detail_html = PhongVuCrawler().fetch_page(url)
                            if detail_html:
                                ctx.save_raw(detail_path, detail_html)
                        if detail_html:
                            enrich_detail(product, detail_html)
                    ctx.emit(map_product(product))
            if not new:
                raise ValueError('Phong Vu API repeated products without progress')
            ctx.finish_page(number)
