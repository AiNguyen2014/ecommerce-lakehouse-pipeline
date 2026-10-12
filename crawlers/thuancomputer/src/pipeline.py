"""Stream listing pages and bounded details using the existing parsers."""
from common.http import listing_pages, run_http
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html
from .parser import parse_listing, next_page
from .product_detail_crawler import crawl_product_detail
from .mapper import map_product


def run(ctx):
    with build_session() as session:
        pages = listing_pages(ctx, session, CATEGORIES[ctx.args.category]['url'],
                              fetch_html, parse_listing, next_page)
        run_http(ctx, session, pages, crawl_product_detail, map_product)
