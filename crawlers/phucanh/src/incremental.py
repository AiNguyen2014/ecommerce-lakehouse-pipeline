"""Opt-in laptop delta pilot; bounded HTTP discovery and post-marker state commit."""
from datetime import datetime, timezone
import hashlib
import json
import logging
from pathlib import Path
import time
from uuid import uuid4

from bs4 import BeautifulSoup

from common.http import listing_pages
from common.queue import DiskQueue
from common.resources import HostLock, MemoryGuard, ResourceLimitError, free_disk_gb
from common.runtime import RunContext
from common.paths import source_paths
from common.writer import StreamingWriter
from config.categories import CATEGORIES
from .crawler import build_session, fetch_html
from .parser import parse_listing, next_page, normalize_url, _objects
from .product_detail_crawler import crawl_product_detail, detail_path
from .mapper import map_product
from .incremental_state import Ledger, identity, detail_reason, record_fingerprint, run_contract


def validate_detail(path, product):
    """Fail closed on a 200 challenge/error page or unrelated Product JSON-LD."""
    soup = BeautifulSoup(path.read_text(encoding='utf-8'), 'html.parser')
    for node in soup.select('script[type="application/ld+json"]'):
        try:
            objects = _objects(json.loads(node.get_text()))
            for value in objects:
                kind = value.get('@type')
                if 'Product' not in (kind if isinstance(kind, list) else [kind]):
                    continue
                url = normalize_url(value.get('url') or value.get('@id'), product['product_url'])
                if url == product['product_url']:
                    return
        except (ValueError, TypeError):
            continue
    raise ValueError('Detail lacks Product JSON-LD matching its requested URL')


def crawl(ctx, ledger, observed_at, session, metrics):
    args = ctx.args
    now = datetime.fromtimestamp(observed_at, timezone.utc)
    options = dict(timeout=args.timeout, max_retries=args.max_retries, delay=args.delay_ms / 1000)
    pages = listing_pages(ctx, session, CATEGORIES[args.category]['url'], fetch_html, parse_listing, next_page)
    selected = 0
    for number, records in pages:
        ctx.items_seen += len(records)
        for listing in records:
            if args.max_products and selected >= args.max_products:
                break
            if not ctx.queue.add('selected', identity(listing), {}):
                continue
            selected += 1
            previous = ledger.get(listing)
            reason = detail_reason(listing, previous, observed_at, args.detail_refresh_hours * 3600)
            if reason:
                metrics[reason] += 1
                product = dict(previous['product']) if previous else {}
                product.update({key: value for key, value in listing.items()
                                if value is not None or key in ('price', 'original_price')})
                path = detail_path(listing['product_url'], ctx.raw_dir)
                cached = path.exists()
                metrics['detail_raw_cache_hits' if cached else 'detail_requests'] += 1
                ctx.check()
                product = crawl_product_detail(product, ctx.raw_dir, session, parse_only=cached, **options)
                validate_detail(path, listing)
                if (listing.get('product_id') is not None and
                        str(product.get('product_id')) != str(listing['product_id'])):
                    raise ValueError('Detail product ID differs from listing identity')
                if (listing.get('price') is not None and product.get('price') is not None and
                        listing['price'] != product['price']):
                    raise ValueError('Listing/detail prices disagree; retain baseline for next attempt')
                detail_at = observed_at
            else:
                metrics['reused'] += 1
                product = dict(previous['product'])
                detail_at = previous['detail_at']
            product['category'] = args.category
            record = map_product(product, now)
            if previous is None or record_fingerprint(record) != previous['record_fingerprint']:
                ctx.emit(record)
            else:
                metrics['unchanged'] += 1
            ledger.stage(ctx.writer.root, listing, record, detail_at, product=product)
            ctx.check()
        ctx.finish_page(number)
        if args.max_products and selected >= args.max_products:
            break


def execute(args, root):
    root = Path(root)
    paths = source_paths('phucanh', args, root)
    output_base = (args.output_root or paths['processed']).resolve()
    output_dir = output_base / f'ingest_date={args.batch_date}' / f'batch={args.batch_id}'
    state_path = getattr(args, 'state_path', None)
    if state_path is None:
        scope = hashlib.sha256(str(output_base).encode('utf-8')).hexdigest()[:16]
        state_path = paths['incremental'] / scope / 'state.sqlite3'
    started = time.monotonic()
    guard = ctx = manifest = None
    replay = False
    status = 'failed'
    metrics = dict.fromkeys(('new', 'changed', 'refresh', 'reused', 'unchanged',
                             'detail_requests', 'detail_raw_cache_hits', 'http_requests', 'decoded_body_bytes'), 0)
    handlers = []
    try:
        if args.category != 'laptop' or args.listing_only or args.parse_only:
            raise ValueError('Incremental pilot requires live laptop discovery and detail enrichment')
        if Path(state_path).resolve().is_relative_to(output_dir):
            raise ValueError('State path must be outside the immutable output batch')
        with HostLock():
            raw_dir = paths['raw'] / f'batch_date={args.batch_date}' / f'run_id={args.batch_id}'
            for path in (raw_dir, output_dir, Path(state_path).parent):
                if free_disk_gb(path) < args.min_free_disk_gb:
                    raise ResourceLimitError('Insufficient free disk before incremental crawl')
            guard = MemoryGuard(args.max_memory_mb)
            guard.check()
            with Ledger(state_path, output_base) as ledger:
                ledger.recover()
                if raw_dir.exists() and any(raw_dir.iterdir()) and not ledger.owns(output_dir):
                    raise ValueError('Raw batch belongs outside this ledger; use a new batch ID')
                contract = run_contract(args.category, CATEGORIES[args.category]['url'], args.start_page,
                                        args.end_page, args.max_products, args.detail_refresh_hours, args.parse_only)
                run = ledger.begin(output_dir, contract, time.time())
                replay = run['replay']
                if replay:
                    manifest = run['manifest']
                else:
                    log_dir = paths['logs']
                    log_dir.mkdir(parents=True, exist_ok=True)
                    handlers = [logging.FileHandler(log_dir / f'crawler_{args.batch_id}.log', encoding='utf-8'),
                                logging.StreamHandler()]
                    logging.basicConfig(level=getattr(logging, args.log_level),
                                        format='%(asctime)s %(levelname)s %(message)s', handlers=handlers, force=True)
                    with StreamingWriter(output_dir, args.category) as writer:
                        with DiskQueue(output_dir / f'_work_{args.category}_{uuid4().hex}.sqlite3') as queue:
                            ctx = RunContext('phucanh', args, root, writer, queue, guard)
                            ctx.check()
                            with build_session() as session:
                                def observe(response, **kwargs):
                                    metrics['http_requests'] += 1
                                    metrics['decoded_body_bytes'] += len(response.content)
                                session.hooks['response'].append(observe)
                                crawl(ctx, ledger, run['observed_at'], session, metrics)
                            ctx.check()
                            writer.flush()
                            metrics.update(pages=ctx.pages, items_seen=ctx.items_seen,
                                           peak_rss_mb=round(guard.peak_rss_mb, 2))
                            manifest = ledger.prepare(output_dir, writer, metrics)
                            writer.finalize()
                            ledger.commit(output_dir)
            status = 'success'
    except Exception as error:
        logging.getLogger('phucanh_incremental').error('%s: %s', type(error).__name__, error)
    finally:
        for handler in handlers:
            logging.getLogger().removeHandler(handler)
            handler.close()
    print(json.dumps({'source': 'phucanh', 'category': args.category, 'mode': 'incremental',
                      'output_kind': 'incremental_delta', 'status': status, 'replay': replay,
                      'records_emitted': manifest['records_emitted'] if manifest else (ctx.writer.count if ctx else 0),
                      'items_selected': manifest['items_selected'] if manifest else 0,
                      'metrics': metrics, 'pages': ctx.pages if ctx else 0,
                      'peak_rss_mb': round(guard.peak_rss_mb, 2) if guard else None,
                      'duration_s': round(time.monotonic() - started, 3),
                      'output_dir': str(output_dir), 'state_path': str(state_path)}, ensure_ascii=True))
    return 0 if status == 'success' else 1
