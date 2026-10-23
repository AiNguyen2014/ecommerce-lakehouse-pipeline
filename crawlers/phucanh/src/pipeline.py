"""Stream Phuc Anh HTML or its observed grouped-category public API."""
import json
import re
from itertools import count
from common.http import listing_pages, run_http, product_identity
from config.categories import CATEGORIES, BASE_URL
from .crawler import build_session, fetch_html
from .parser import parse_listing, next_page, parse_api_products
from .product_detail_crawler import crawl_product_detail
from .mapper import map_product


def api_pages(ctx, session, html, options):
    category_id = re.search(r"const\s+CATEGORY_ID\s*=\s*['\"](\d+)['\"]", html)
    if category_id is None:
        raise ValueError('No products/category ID parsed; no completion marker')
    category_id = category_id.group(1)
    del html
    args = ctx.args
    full = getattr(args, 'until_end', False)
    seen, unique, expected = 0, 0, None
    for number in (count(args.start_page) if args.end_page is None else range(args.start_page, args.end_page + 1)):
        if number > 10000:
            raise ValueError('Grouped API exceeded 10000 pages')
        path = ctx.raw_dir / args.category / f'api-page-{number:04d}.json'
        url = (f'{BASE_URL}/ajax/get_json.php?action=product&action_type=product-list'
               f'&category={category_id}&type=&sort=order&show=30&page={number}')
        if not path.exists():
            if args.parse_only:
                raise FileNotFoundError(path)
            ctx.save_raw(path, fetch_html(url, session, **options))
        ctx.check()
        payload = json.loads(path.read_text(encoding='utf-8'))
        if full and (not isinstance(payload.get('list'),list) or 'total' not in payload):
            raise ValueError('Grouped API items/total contract missing')
        value = payload.get('total', 0)
        if full and not (type(value) is int or (isinstance(value,str) and value.isdecimal())):
            raise ValueError('Grouped API total is not an integer')
        records = parse_api_products(payload, args.category)
        if full and len(records) != len(payload['list']):
            raise ValueError('Grouped API contains unparseable products')
        total = int(payload.get('total', 0))
        del payload
        if full and (total < 0 or (expected is not None and expected != total)):
            raise ValueError('Grouped API total changed during crawl')
        expected = total
        seen += len(records)
        for product in records:
            if ctx.queue.add('catalog_identity', product_identity(product), {}):
                unique += 1
        if not records:
            if getattr(args, "until_end", False):
                if seen != total:
                    raise ValueError("Grouped API ended before declared total")
                ctx.expected_catalog_count = unique
                ctx.mark_catalog_end("grouped_api_empty_page")
            break
        yield number, records
        del records
        if number * 30 >= total:
            if getattr(args, "until_end", False):
                if seen != total:
                    raise ValueError("Grouped API count differs from declared total")
                ctx.expected_catalog_count = unique
                ctx.mark_catalog_end("grouped_api_total")
            break


def run(ctx):
    with build_session() as session:
        args = ctx.args
        if getattr(args, 'until_end', False):
            # Grouped pages may contain only promotional cards. Full mode uses
            # the same public category API verified for regular/grouped pages.
            path = ctx.raw_dir / args.category / 'catalog-bootstrap.html'
            options = dict(timeout=args.timeout,max_retries=args.max_retries,delay=args.delay_ms / 1000)
            if not path.exists():
                if args.parse_only:
                    raise FileNotFoundError(path)
                ctx.save_raw(path,fetch_html(CATEGORIES[args.category]['url'],session,**options))
            pages = api_pages(ctx,session,path.read_text(encoding='utf-8'),options)
        else:
            pages = listing_pages(ctx, session, CATEGORIES[ctx.args.category]['url'],
                                  fetch_html, parse_listing, next_page, fallback=api_pages)
        run_http(ctx, session, pages, crawl_product_detail, map_product,
                 allow_repeated=getattr(args, 'until_end', False))
