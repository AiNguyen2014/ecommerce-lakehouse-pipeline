"""Offline memory comparison using the real legacy/new Hoang Ha orchestration."""
import argparse
import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch
import psutil

parser = argparse.ArgumentParser()
parser.add_argument('variant', choices=['before', 'after'])
parser.add_argument('--pages', type=int, required=True)
args = parser.parse_args()
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'hoanghamobile'))
from config.categories import CATEGORIES
from src import crawler, parser as site_parser

peak = [0]
process = psutil.Process()


def sample():
    peak[0] = max(peak[0], process.memory_info().rss / 1024 ** 2)


def fetch(url, *a, **kw):
    sample()
    return url.rsplit('?page=', 1)[1] if '?page=' in url else '1'


def parse(html, category, url):
    number = int(html)
    sample()
    return [{'product_url': f'https://hoanghamobile.com/item-{number}-{index}',
             'name': f'Laptop {number}-{index}', 'description': f'{number}-{index}-' + 'x' * 8192,
             'price': 10000000, 'category': category, 'sku': f'{number}-{index}'} for index in range(25)]


def next_page(html, url):
    number = int(html) + 1
    return CATEGORIES['laptop']['url'] + f'?page={number}' if number <= args.pages else None


with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    with patch.object(crawler, 'fetch_html', fetch), patch.object(crawler, 'parse_listing', parse), patch.object(crawler, 'next_page', next_page):
        if args.variant == 'before':
            with crawler.build_session() as session:
                records = crawler.crawl_category('laptop', CATEGORIES['laptop']['url'], root / 'raw', session, max_pages=args.pages)
            sample()
            site_parser.export_products(records, root / 'output')
            count = len(records)
            sample()
        else:
            from src import main
            from src import pipeline
            main.PROJECT_ROOT = root
            sys.argv = ['synthetic', '--category', 'laptop', '--max-pages', str(args.pages),
                        '--listing-only', '--min-free-disk-gb', '0', '--log-level', 'ERROR']
            with patch.object(pipeline, 'fetch_html', fetch), patch.object(pipeline, 'parse_listing', parse), patch.object(pipeline, 'next_page', next_page):
                assert main.main() == 0
            path = next((root / 'data/processed').rglob('products_laptop.json'))
            with path.open(encoding='utf-8') as handle:
                count = sum(1 for _ in handle)
            sample()
print(json.dumps({'variant': args.variant, 'pages': args.pages, 'records': count,
                  'sampled_peak_python_rss_mb': round(peak[0], 2)}))
