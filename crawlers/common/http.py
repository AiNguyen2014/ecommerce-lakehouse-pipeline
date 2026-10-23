"""Page-sized HTTP orchestration; parsers/fetchers stay owned by each source."""
import json


def product_identity(product):
    identifier = product.get('product_id')
    if identifier not in (None, ''):
        return json.dumps([str(identifier), product.get('sku')], ensure_ascii=True)
    return product['product_url']


def listing_pages(ctx, session, url, fetch, parse, next_page, *, fallback=None, verify_page=None, cache_namespace=None):
    args = ctx.args
    number = 1
    options = dict(timeout=args.timeout, max_retries=args.max_retries, delay=args.delay_ms / 1000)
    while url and (args.end_page is None or number <= args.end_page):
        if number > 10000:
            raise ValueError('Listing exceeded 10000 pages without terminal evidence')
        if not ctx.queue.add('page_urls', url, {}):
            if getattr(args, 'until_end', False):
                raise ValueError('Pagination cycle; catalog is incomplete')
            break
        folder = ctx.raw_dir / args.category
        if cache_namespace is not None:
            folder = folder / cache_namespace
        path = folder / f'page-{number:04d}.html'
        if not path.exists():
            if args.parse_only:
                raise FileNotFoundError(path)
            ctx.save_raw(path, fetch(url, session, **options))
        ctx.check()
        html = path.read_text(encoding='utf-8')
        if verify_page is not None:
            verify_page(html, number)
        records = parse(html, args.category, url)
        if not records:
            if number == 1 and fallback is not None:
                fallback_pages = fallback(ctx, session, html, options)
                del html
                yield from fallback_pages
                return
            raise ValueError(f'No products parsed: {url}; check HTML/selectors')
        next_url = next_page(html, url)
        del html
        if number >= args.start_page:
            yield number, records
        else:
            ctx.finish_page(number)
        del records
        url = next_url
        number += 1
    if not url and getattr(args, 'until_end', False):
        ctx.mark_catalog_end('html_no_next_link')


def run_http(ctx, session, pages, detail, map_product, *, allow_repeated=False):
    args = ctx.args
    options = dict(timeout=args.timeout, max_retries=args.max_retries, delay=args.delay_ms / 1000)
    for number, records in pages:
        new = 0
        ctx.items_seen += len(records)
        for product in records:
            if args.max_products and ctx.writer.count + new >= args.max_products:
                break
            if ctx.queue.add('detail', product_identity(product), product):
                new += 1
        del records
        while job := ctx.queue.next('detail'):
            key, product = job
            url = product['product_url']
            if not args.listing_only:
                # Existing cache is read, never replaced by a retry.
                from hashlib import sha256
                path = ctx.raw_dir / 'details' / (sha256(url.encode('utf-8')).hexdigest() + '.html')
                cached = args.parse_only or path.exists()
                product = detail(product, ctx.raw_dir, session, parse_only=cached, **options)
            ctx.emit(map_product(product))
            ctx.queue.done('detail', key)
            if not args.listing_only:
                ctx.check()
        ctx.finish_page(number)
        full = getattr(args, 'until_end', False)
        if not new and full and not allow_repeated:
            raise ValueError('Repeated listing page without new products; catalog is incomplete')
        if (not new and not (full and allow_repeated)) or (args.max_products and ctx.writer.count >= args.max_products):
            break
