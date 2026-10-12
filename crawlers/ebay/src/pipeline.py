"""Stream one marketplace/keyword; all real API requests retain shared quota."""
import json
import os
from hashlib import sha256
from dotenv import load_dotenv
from config.categories import CATEGORIES
from crawler.auth import TokenManager
from crawler.ebay_client import EbayClient
from crawler.rate_limiter import DailyRateLimiter
from crawler.state_store import ItemStateStore
from crawler.search import search_items
from crawler.item_detail import get_item
from crawler.mapper import map_item


def int_env(name, default):
    try:
        return max(1, int(os.getenv(name, str(default))))
    except ValueError:
        return default


def run(ctx):
    load_dotenv(ctx.root / '.env')
    args = ctx.args
    unit = CATEGORIES[args.category]
    marketplace = unit['marketplace']
    keyword = unit['api_params']['q']
    database = ctx.root / 'state/ebay.sqlite3'
    limiter = DailyRateLimiter(database, int_env('DAILY_CALL_LIMIT', 5000), int_env('SAFETY_MARGIN', 50))
    client = EbayClient(TokenManager(), limiter, base_url=os.getenv('EBAY_BROWSE_BASE_URL', 'https://api.ebay.com/buy/browse/v1'))
    state = ItemStateStore(database)
    limit = args.max_items_per_keyword or int_env('EBAY_MAX_ITEMS_PER_KEYWORD', 200)
    for number in range(args.start_page, args.end_page + 1):
        path = ctx.raw_dir / args.category / f'search-page-{number:04d}.json'
        if not path.exists():
            if args.parse_only:
                raise FileNotFoundError(path)
            ctx.before_request()
            response = search_items(client, marketplace, keyword, 200, (number - 1) * 200)
            ctx.save_raw(path, json.dumps(response, ensure_ascii=False))
            del response
        ctx.check()
        response = json.loads(path.read_text(encoding='utf-8'))
        summaries = response.get('itemSummaries', [])
        has_next = bool(response.get('next'))
        del response
        new = 0
        ctx.items_seen += len(summaries)
        for summary in summaries:
            if ctx.writer.count + new >= limit:
                break
            item_id = summary.get('itemId')
            if item_id and ctx.queue.add('detail', item_id, summary):
                new += 1
        del summaries
        while job := ctx.queue.next('detail'):
            item_id, summary = job
            revision = summary.get('sellerItemRevision')
            previous = state.get(marketplace, item_id)
            detail_path = ctx.raw_dir / args.category / 'details' / (sha256(item_id.encode()).hexdigest() + '.json')
            if detail_path.exists():
                detail = json.loads(detail_path.read_text(encoding='utf-8'))
            elif args.mode != 'full' and revision is not None and previous and previous['seller_item_revision'] == revision and previous.get('detail'):
                detail = dict(previous['detail'])
                detail.update({key: summary[key] for key in ('price', 'marketingPrice', 'estimatedAvailabilities') if key in summary})
                ctx.save_raw(detail_path, json.dumps(detail, ensure_ascii=False))
            else:
                if args.parse_only:
                    raise FileNotFoundError(detail_path)
                ctx.before_request()
                detail = get_item(client, marketplace, item_id)
                ctx.save_raw(detail_path, json.dumps(detail, ensure_ascii=False))
            ctx.check()
            ctx.emit(map_item(detail, marketplace, unit['category_group']))
            # Do not advance legacy item state before the output is durable.
            # Revision cache is read-only until phase 3 installs the commit ledger.
            ctx.queue.done('detail', item_id)
        ctx.finish_page(number)
        if not new or not has_next or ctx.writer.count >= limit:
            break
