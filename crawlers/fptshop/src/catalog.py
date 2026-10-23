"""Full FPT category via observed skipCount API and existing detail parser."""
import json
import logging
from hashlib import sha256
from urllib.parse import urljoin, urlparse

import requests

from common.catalog import fetch_json
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html
from .parser import parse_product_detail_page, _extract_nested_specifications
from .mapper import map_product


def decode(data):
    if data.get('validSlug') is False:
        raise ValueError('FPT category slug is invalid')
    return data['items'], data['totalCount']


def product_url(item):
    url = urljoin('https://fptshop.com.vn/', item['slug'])
    parsed = urlparse(url)
    if (parsed.scheme != 'https' or parsed.hostname != 'fptshop.com.vn' or
            parsed.username or parsed.password or parsed.port not in (None,443)):
        raise ValueError('FPT product URL is outside retailer')
    return url


def catalog_pages(ctx, session, slug):
    """Partition by price to avoid shifting rankings and the API offset limit."""
    endpoint = 'https://papi.fptshop.com.vn/gw/v1/public/fulltext-search-service/category'
    requests_made = 0

    def read(low=None, high=None, skip=0):
        nonlocal requests_made
        requests_made += 1
        if requests_made > 10000:
            raise ValueError('FPT catalog exceeded 10000 partition requests')
        body = dict(skipCount=skip, maxResultCount=50, sortMethod='gia-cao-dan',
                    slug=slug, categoryType='category', location={})
        name = 'root' if low is None else f'range-{low}-{high}-offset-{skip}'
        if low is not None:
            body['filter'] = {'muc-gia': [f'{low}-{high}']}
        path = ctx.raw_dir / ctx.args.category / 'catalog-v2' / f'{name}.json'
        if not path.exists():
            if ctx.args.parse_only:
                raise FileNotFoundError(path)
            ctx.save_raw(path, json.dumps(fetch_json(ctx, session, endpoint, body), ensure_ascii=False))
        data = json.loads(path.read_text(encoding='utf-8'))
        if low is not None and data.get('validSlug') is False and data.get('totalCount') == 0 and data.get('items') == []:
            # FPT marks a valid category's empty price filter as invalidSlug.
            items, total = [], 0
        else:
            items, total = decode(data)
        if not isinstance(items, list) or type(total) is not int or total < 0:
            raise ValueError('FPT listing items/total contract changed')
        if len(items) != min(50, max(0, total - skip)):
            raise ValueError('FPT listing response is truncated')
        return data

    def walk(data, low, high):
        items, total = data['items'], data['totalCount']
        if total <= 50:
            if items:
                yield items
            return total
        if low < high:
            midpoint = (low + high) // 2
            left = yield from walk(read(low, midpoint), low, midpoint)
            right = yield from walk(read(midpoint + 1, high), midpoint + 1, high)
            if left + right != total:
                raise ValueError('FPT catalog changed total across price partitions; retry a fresh observation')
        else:
            # Equal-price products cannot be split further by price. Page only
            # within the public limit and verify distinct identities below.
            if total > 1050:
                raise ValueError('FPT equal-price partition exceeds API offset limit')
            yield items
            for skip in range(50, total, 50):
                following = read(low, high, skip)
                if following['totalCount'] != total:
                    raise ValueError('FPT equal-price partition changed total')
                yield following['items']
        return total

    root = read()
    if root.get('validSlug') is not True:
        raise ValueError('FPT category slug is not confirmed valid')
    expected = root['totalCount']
    upper = 0
    if expected > 50:
        prices = [f for f in root.get('filter', {}).get('advancedFilter', []) if f.get('key') == 'muc-gia']
        if len(prices) != 1 or type(prices[0].get('max')) is not int or prices[0]['max'] < 0:
            raise ValueError('FPT price partition bounds missing')
        upper = prices[0]['max']
    count, number = 0, 0
    for items in walk(root, 0, upper):
        for item in items:
            if item.get('code') in (None, ''):
                raise ValueError('FPT listing product has no identity')
            product_url(item)
            if not ctx.queue.add('catalog_identity', str(item['code']), {}):
                raise ValueError('FPT partition contains duplicate product identity')
        count += len(items)
        number += 1
        yield number, items
    if count != expected:
        raise ValueError('FPT distinct product count differs from declared catalog total')
    ctx.expected_catalog_count = expected
    ctx.mark_catalog_end('api_price_partitions')


def listing_product(item, category):
    if item.get('code') in (None, '') or not isinstance(item.get('name'), str) or not item['name'].strip():
        raise ValueError('FPT listing product has no identity/name')
    brand, image = item.get('brand'), item.get('image')
    return dict(product_id=str(item['code']), product_name=item['name'], category=category,
        product_url=product_url(item), brand=brand.get('name') if isinstance(brand, dict) else brand,
        price=item.get('currentPrice') if item.get('currentPrice') is not None else item.get('price'),
        original_price=item.get('originalPrice'), stock_quantity=item.get('totalInventory'),
        image_url=image.get('src') if isinstance(image, dict) else image,
        specifications=_extract_nested_specifications(item))


def run(ctx):
    args = ctx.args
    slug = urlparse(CATEGORIES[args.category]['url']).path.strip('/')
    with build_session() as session:
        session.headers['Origin'] = 'https://fptshop.com.vn'
        for number, items in catalog_pages(ctx, session, slug):
            new = 0
            for item in items:
                ctx.items_seen += 1
                listing = listing_product(item, args.category)
                url = listing['product_url']
                if not ctx.queue.add('seen', str(item['code']), {}):
                    continue
                new += 1
                path = ctx.raw_dir / 'details' / (sha256(url.encode()).hexdigest() + '.html')
                missing = path.with_suffix('.404.json')
                if missing.exists():
                    evidence = json.loads(missing.read_text(encoding='utf-8'))
                    if evidence != {'url': url, 'status': 404}:
                        raise ValueError('FPT missing detail evidence does not match product')
                    ctx.emit(map_product(listing))
                    ctx.check()
                    continue
                if not path.exists():
                    if args.parse_only:
                        raise FileNotFoundError(path)
                    ctx.before_request()
                    try:
                        html = fetch_html(url, session=session, timeout=args.timeout,
                                          max_retries=args.max_retries, raise_on_not_found=True)
                    except requests.HTTPError as error:
                        if error.response is None or error.response.status_code != 404:
                            raise
                        product = listing
                        ctx.save_raw(missing, json.dumps({'url': url, 'status': 404}))
                        logging.getLogger(__name__).warning('FPT detail returned 404; retaining public API product: %s', url)
                        ctx.emit(map_product(product))
                        ctx.check()
                        continue
                    if not html:
                        raise ValueError('FPT detail returned an empty successful response')
                    ctx.save_raw(path,html)
                ctx.check()
                product = parse_product_detail_page(path.read_text(encoding='utf-8'),url,args.category)
                if not product:
                    raise ValueError('FPT detail could not be parsed')
                # Listing code/offer identify this product; HTML adds details.
                product.update({key: value for key, value in listing.items() if value not in (None, '', {})})
                ctx.emit(map_product(product))
                ctx.check()
            if not new:
                raise ValueError('FPT API repeated products without progress')
            ctx.finish_page(number)
