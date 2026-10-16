"""Stream FPT's verified skipCount chunks; HTML extraction stays unchanged."""
import os
from hashlib import sha256
from common.browser import BrowserSession
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html, extract_product_links, extract_next_page_urls
from .parser import parse_product_detail_page
from .mapper import map_product


def run(ctx):
    if getattr(ctx.args, "until_end", False):
        from .catalog import run as run_catalog
        return run_catalog(ctx)
    args = ctx.args
    url = CATEGORIES[args.category]['url']
    use_browser = os.getenv('USE_BROWSER_LOAD_MORE', '1').lower() in {'1', 'true', 'yes'}
    transport = getattr(args, 'listing_transport', 'auto')
    options = {}
    if transport != 'auto':
        use_browser = transport == 'browser'
        options = dict(timeout=args.timeout, max_retries=args.max_retries)
    with build_session() as session, BrowserSession(ctx) as browser:
        if not use_browser:
            ctx.queue.add('pages', url, {'number': 1})
        number = args.start_page if use_browser else 1
        while number <= args.end_page:
            if not use_browser:
                job = ctx.queue.next('pages')
                if job is None:
                    break
                current, payload = job
                number = payload['number']
                if number > args.end_page:
                    break
            else:
                current = url
            path = ctx.raw_dir / args.category / f'page_{number}.html'
            if use_browser:
                path = browser.listing(current, number, path, kind='fptshop',
                                       selectors='a[title][aria-label][href]',
                                       load_more="button:has-text('Xem thêm'):has-text('kết quả')")
                if path is None:
                    break
                browser.recycle()
            elif not path.exists():
                if args.parse_only:
                    raise FileNotFoundError(path)
                ctx.before_request()
                ctx.save_raw(path, fetch_html(current, session=session, **options))
            ctx.check(browser.recycle)
            html = path.read_text(encoding='utf-8')
            links = extract_product_links(html, current, url)
            if not links:
                raise ValueError(f'No FPT product links parsed: {path}')
            if not use_browser:
                for next_url in extract_next_page_urls(html, url):
                    ctx.queue.add('pages', next_url, {'number': number + 1})
                ctx.queue.done('pages', current)
            del html
            new = 0
            if number >= args.start_page:
                ctx.items_seen += len(links)
                for product_url in links:
                    if args.max_products and ctx.writer.count + new >= args.max_products:
                        break
                    if ctx.queue.add('detail', product_url, {}):
                        new += 1
                del links
                while job := ctx.queue.next('detail'):
                    product_url, _ = job
                    detail = ctx.raw_dir / 'details' / (sha256(product_url.encode()).hexdigest() + '.html')
                    if not detail.exists():
                        if args.parse_only:
                            raise FileNotFoundError(detail)
                        ctx.before_request()
                        html = fetch_html(product_url, session=session, **options)
                        if not html:
                            raise ValueError(f'Missing FPT detail: {product_url}')
                        ctx.save_raw(detail, html)
                        del html
                    ctx.check(browser.recycle)
                    product = parse_product_detail_page(detail.read_text(encoding='utf-8'), product_url, args.category)
                    if not product:
                        raise ValueError(f'Could not parse FPT detail: {product_url}')
                    ctx.emit(map_product(product))
                    ctx.queue.done('detail', product_url)
                    ctx.check(browser.recycle)
            ctx.finish_page(number, browser.recycle)
            if number >= args.start_page and (not new or (args.max_products and ctx.writer.count >= args.max_products)):
                break
            number += 1
