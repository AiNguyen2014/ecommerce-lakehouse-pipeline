"""Offline eBay page fixture: legacy accumulation vs actual streaming pipeline."""
import argparse
import json
import sys
import tempfile
import types
from pathlib import Path
import psutil

parser = argparse.ArgumentParser()
parser.add_argument('variant', choices=['before', 'after'])
parser.add_argument('--pages', type=int, default=5)
args = parser.parse_args()
root_source = Path(__file__).resolve().parents[2] / 'ebay'
sys.path.insert(0, str(root_source))
sys.path.insert(0, str(root_source.parent))
package = types.ModuleType('crawler')
package.__path__ = [str(root_source / 'crawler')]
sys.modules['crawler'] = package
auth = types.ModuleType('crawler.auth')
auth.TokenManager = lambda: None
sys.modules['crawler.auth'] = auth
client_module = types.ModuleType('crawler.ebay_client')
process = psutil.Process()
peak = [0]


def sample():
    peak[0] = max(peak[0], process.memory_info().rss / 1024 ** 2)


class Client:
    def __init__(self, token=None, limiter=None, **kwargs):
        pass

    def request(self, path, marketplace, params=None):
        sample()
        if 'search' in path:
            offset = params['offset']
            return {'itemSummaries': [{'itemId': f'id-{offset+index}'} for index in range(200)],
                    'next': 'more' if offset // 200 + 1 < args.pages else None}
        item_id = path.rsplit('/', 1)[-1]
        return {'itemId': item_id, 'title': f'Laptop {item_id}',
                'description': item_id + 'x' * 8192,
                'price': {'value': '100', 'currency': 'USD'}}


client_module.EbayClient = Client
sys.modules['crawler.ebay_client'] = client_module
from crawler.search import search_items
from crawler.item_detail import get_item
from crawler.mapper import map_item
from crawler.writer import write_batch

with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    if args.variant == 'before':
        client = Client()
        candidates = {}
        for page in range(args.pages):
            response = search_items(client, 'EBAY_US', 'laptop', 200, page * 200)
            for summary in response['itemSummaries']:
                candidates.setdefault(summary['itemId'], summary)
        records = [map_item(get_item(client, 'EBAY_US', item_id), 'EBAY_US', 'computer') for item_id in candidates]
        sample()
        write_batch(root, '2026-10-10', '20261010T000000Z', 'EBAY_US', records)
        sample()
        count = len(records)
    else:
        import main
        main.PROJECT_ROOT = root
        sys.argv = ['synthetic', '--category', 'ebay_us__computer__laptop', '--max-pages', str(args.pages),
                    '--max-items-per-keyword', str(args.pages * 200), '--min-free-disk-gb', '0', '--delay-ms', '0', '--log-level', 'ERROR']
        assert main.main() == 0
        path = next((root / 'data/processed').rglob('products_*.json'))
        with path.open(encoding='utf-8') as handle:
            count = sum(1 for _ in handle)
        sample()
print(json.dumps({'variant': args.variant, 'pages': args.pages, 'records': count,
                  'sampled_peak_python_rss_mb': round(peak[0], 2), 'real_api_calls': 0}))
