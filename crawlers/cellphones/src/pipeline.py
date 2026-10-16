"""Page-sized CellphoneS orchestration using unchanged HTML extraction."""
from hashlib import sha256
from common.browser import BrowserSession
from .crawler import PRODUCT_SELECTORS, LOAD_MORE_SELECTORS
from .parser import parse_html, parse_product_detail
from .mapper import map_product
from config.categories import CATEGORIES


def run(ctx):
    if getattr(ctx.args, "until_end", False):
        from .catalog import run as run_catalog
        return run_catalog(ctx)
    if getattr(ctx.args, 'listing_transport', 'browser') == 'http':
        from .http_pipeline import run as run_http
        return run_http(ctx)
    args = ctx.args
    detail_count = 0
    with BrowserSession(ctx) as browser:
        for number in range(args.start_page, args.end_page + 1):
            path = ctx.raw_dir / args.category / f'page-{number:04d}' / f'{args.category}.html'
            if args.parse_only and number == 1 and not path.exists():
                legacy = ctx.raw_dir / f'{args.category}.html'
                if legacy.exists():
                    path = legacy
            path = browser.listing(CATEGORIES[args.category]['url'], number, path,
                                   kind='cellphones', selectors=PRODUCT_SELECTORS, load_more=LOAD_MORE_SELECTORS)
            if path is None:
                break
            records = parse_html(path)
            if not records:
                raise ValueError(f'No products parsed from {path}')
            new = 0
            for product in records:
                ctx.items_seen += 1
                if ctx.queue.add('detail', product['product_url'], product):
                    new += 1
            del records
            while job := ctx.queue.next('detail'):
                url, product = job
                if not args.listing_only and (args.max_details is None or detail_count < args.max_details):
                    detail = ctx.raw_dir / 'details' / (sha256(url.encode()).hexdigest() + '.html')
                    browser.detail(url, detail)
                    parse_product_detail(detail.read_text(encoding='utf-8'), product)
                    detail_count += 1
                ctx.emit(map_product(product))
                ctx.queue.done('detail', url)
                if not args.listing_only:
                    ctx.check(browser.recycle)
            ctx.finish_page(number, browser.recycle)
            if not new or path == ctx.raw_dir / f'{args.category}.html':
                break
