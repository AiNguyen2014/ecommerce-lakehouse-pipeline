"""Phong Vu currently has one verified HTML page per category."""
from config.categories import CATEGORIES
from .crawler import PhongVuCrawler
from .parser import parse_category_file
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
    for product in products:
        ctx.items_seen += 1
        key = product.get('product_url') or product.get('sku')
        if ctx.queue.add('seen', key, {}):
            ctx.emit(map_product(product))
    del products
    ctx.finish_page(1)
