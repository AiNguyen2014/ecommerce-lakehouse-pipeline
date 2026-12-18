"""Phong Vu currently has one verified HTML page per category."""
from config.categories import CATEGORIES
from hashlib import sha256
from .crawler import PhongVuCrawler
from .parser import parse_category_file
from .catalog import enrich_detail
from .mapper import map_product


def run(ctx):
    if getattr(ctx.args, "until_end", False):
        from .catalog import run as run_catalog
        return run_catalog(ctx)
    path = ctx.raw_dir / ctx.args.category / f'{ctx.args.category}.html'
    if not path.exists():
        if ctx.args.parse_only:
            legacy = ctx.raw_dir / f'{ctx.args.category}.html'
            if not legacy.exists():
                raise FileNotFoundError(path)
            path = legacy
        else:
            crawler = PhongVuCrawler()
            try:
                html = crawler.fetch_page(CATEGORIES[ctx.args.category]['url'])
                if not html:
                    raise ValueError('No HTML received from Phong Vu')
                ctx.save_raw(path, html)
                del html
            finally:
                crawler.session.close()
    ctx.check()
    products = parse_category_file(path)
    crawler = PhongVuCrawler()
    try:
        for product in products:
            ctx.items_seen += 1
            key = product.get('product_url') or product.get('sku')
            if not ctx.queue.add('seen', key, {}):
                continue
            if not getattr(ctx.args, 'listing_only', False) and product.get('product_url'):
                detail_path = ctx.raw_dir / 'details' / (sha256(product['product_url'].encode()).hexdigest() + '.html')
                if detail_path.exists():
                    detail_html = detail_path.read_text(encoding='utf-8')
                else:
                    detail_html = crawler.fetch_page(product['product_url'])
                    if detail_html:
                        ctx.save_raw(detail_path, detail_html)
                if detail_html:
                    enrich_detail(product, detail_html)
            ctx.emit(map_product(product))
    finally:
        crawler.session.close()
    del products
    ctx.finish_page(1)
