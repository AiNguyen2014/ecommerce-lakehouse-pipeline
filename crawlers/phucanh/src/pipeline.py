"""Stream Phuc Anh HTML or its observed grouped-category public API."""
import json
import re
from common.http import listing_pages, run_http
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
    for number in range(args.start_page, args.end_page + 1):
        path = ctx.raw_dir / args.category / f'api-page-{number:04d}.json'
        url = (f'{BASE_URL}/ajax/get_json.php?action=product&action_type=product-list'
               f'&category={category_id}&type=&sort=order&show=30&page={number}')
        if not path.exists():
            if args.parse_only:
                raise FileNotFoundError(path)
            ctx.save_raw(path, fetch_html(url, session, **options))
        ctx.check()
        payload = json.loads(path.read_text(encoding='utf-8'))
        records = parse_api_products(payload, args.category)
        total = int(payload.get('total', 0))
        del payload
        if not records:
            break
        yield number, records
        del records
        if number * 30 >= total:
            break


def run(ctx):
    with build_session() as session:
        pages = listing_pages(ctx, session, CATEGORIES[ctx.args.category]['url'],
                              fetch_html, parse_listing, next_page, fallback=api_pages)
        run_http(ctx, session, pages, crawl_product_detail, map_product)
