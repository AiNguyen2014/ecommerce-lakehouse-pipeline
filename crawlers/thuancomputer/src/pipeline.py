"""Stream listing pages and bounded details using the existing parsers."""
from common.http import listing_pages, run_http
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html
from .parser import parse_listing, next_page, catalog_url, verify_catalog_page
from .product_detail_crawler import crawl_product_detail
from .mapper import map_product


def run(ctx):
    with build_session() as session:
        full = getattr(ctx.args, 'until_end', False)
        url = CATEGORIES[ctx.args.category]['url']
        following = next_page
        if full:
            url = catalog_url(url)
            following = lambda html, page_url: catalog_url(next_page(html, page_url))
        pages = listing_pages(ctx, session, url, fetch_html, parse_listing, following,
                              verify_page=verify_catalog_page if full else None,
                              cache_namespace='catalog-date-v2' if full else None)
        run_http(ctx, session, pages, crawl_product_detail, map_product, allow_repeated=full)
