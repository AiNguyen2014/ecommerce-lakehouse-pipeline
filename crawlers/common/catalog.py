"""Bounded HTTP pages with explicit terminal evidence for catalog snapshots."""
import json
import time

import requests

from .resources import ResourceLimitError


def fetch_json(ctx, session, url, body):
    args = ctx.args
    for attempt in range(args.max_retries + 1):
        ctx.before_request()
        try:
            with session.post(url, json=body, timeout=args.timeout, stream=True, allow_redirects=False) as response:
                if response.is_redirect:
                    raise ValueError('Listing API redirected; contract needs review')
                response.raise_for_status()
                content = bytearray()
                for chunk in response.iter_content(65536):
                    if len(content) + len(chunk) > 8 * 1024**2:
                        raise ResourceLimitError('Listing API body exceeds 8 MiB')
                    content.extend(chunk)
                return json.loads(content)
        except requests.RequestException as error:
            code = error.response.status_code if error.response is not None else None
            if attempt == args.max_retries or (code is not None and code < 500):
                raise
            time.sleep(2 ** attempt)


def api_pages(ctx, session, request_for_page, decode):
    """Read to declared total or empty page; totals must remain consistent and match."""
    number, count, expected = 1, 0, None
    args = ctx.args
    while args.end_page is None or number <= args.end_page:
        if number > 10000:
            raise ValueError('Listing exceeded 10000 pages without terminal evidence')
        path = ctx.raw_dir / args.category / f'api-page-{number:04d}.json'
        if not path.exists():
            if args.parse_only:
                raise FileNotFoundError(path)
            url, body = request_for_page(number)
            ctx.save_raw(path, json.dumps(fetch_json(ctx, session, url, body), ensure_ascii=False))
        data = json.loads(path.read_text(encoding='utf-8'))
        items, total = decode(data)
        del data
        if not isinstance(items, list) or (total is not None and (type(total) is not int or total < 0)):
            raise ValueError('Listing API items/total contract changed')
        if expected is not None and total != expected:
            raise ValueError('Catalog changed total during crawl; retry a fresh observation')
        expected = total
        if not items:
            if expected is not None and count != expected:
                raise ValueError(f'Catalog ended at {count} items, expected {expected}')
            ctx.expected_catalog_count = expected
            ctx.mark_catalog_end('api_empty_page')
            return
        count += len(items)
        if expected is not None and count > expected:
            raise ValueError('API returned more items than its declared total')
        if number >= args.start_page:
            yield number, items
        else:
            ctx.finish_page(number)
        if expected is not None and count == expected:
            ctx.expected_catalog_count = expected
            ctx.mark_catalog_end('api_declared_total')
            return
        number += 1
