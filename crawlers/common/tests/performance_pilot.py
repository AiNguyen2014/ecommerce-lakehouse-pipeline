"""Explicit one-source, at-most-two-page pilot, before/after process-tree sampling.

Use from a source directory. Raw/output artifacts go to a fresh local pilot folder.
Only the six Vietnamese suppliers are in scope for crawler performance probes.
"""
import argparse
import importlib
import json
import os
import sys
import threading
import time
from pathlib import Path
from uuid import uuid4
import psutil

parser = argparse.ArgumentParser()
parser.add_argument('source', choices=['cellphones', 'phongvu', 'fptshop', 'hoanghamobile', 'phucanh', 'thuancomputer'])
parser.add_argument('variant', choices=['before', 'after'])
parser.add_argument('--pages', type=int, choices=[1, 2], default=1)
parser.add_argument('--start-page', type=int, choices=[1, 2], default=1)
options = parser.parse_args()
sys.path.insert(0, str(Path.cwd()))
root = Path.cwd() / '.runtime/pilots' / f'{options.variant}-{uuid4().hex}'
root.mkdir(parents=True)
category = 'laptops' if options.source == 'fptshop' else 'laptop'
from config.categories import CATEGORIES
peak = [0.0]
stop = threading.Event()


def sample():
    process = psutil.Process()
    while not stop.is_set():
        try:
            rss = sum(p.memory_info().rss for p in [process, *process.children(recursive=True)] if p.is_running()) / 1024 ** 2
            peak[0] = max(peak[0], rss)
        except psutil.NoSuchProcess:
            pass
        stop.wait(0.02)


sampler = threading.Thread(target=sample, daemon=True)
sampler.start()
started = time.monotonic()
try:
    if options.variant == 'after':
        entry = importlib.import_module('src.main')
        entry.PROJECT_ROOT = root
        sys.argv = ['pilot', '--category', category, '--max-pages', str(options.pages),
                    '--start-page', str(options.start_page),
                    '--batch-id', '20261010T000000Z', '--min-free-disk-gb', '0']
        if options.source != 'phongvu':
            if options.source == 'cellphones' or options.source in {'hoanghamobile', 'phucanh', 'thuancomputer'}:
                sys.argv += ['--listing-only']
            if options.source != 'cellphones':
                sys.argv += ['--max-products', '5']
        exit_code = entry.main()
        if exit_code:
            raise RuntimeError(f'After pilot failed with code {exit_code}')
        output = next((root / 'data/processed').rglob('products_*.json'))
        count = sum(1 for _ in output.open(encoding='utf-8'))
    else:
        if options.source == 'cellphones':
            from src.crawler import crawl_html
            from src.parser import parse_html, export_products
            path = crawl_html(CATEGORIES[category]['url'], root / 'raw', filename_stem=category,
                              max_clicks=options.pages - 1)
            products = parse_html(path)
            export_products(products, root / 'output', category)
        elif options.source == 'phongvu':
            from src.crawler import PhongVuCrawler
            from src.parser import parse_category_file
            from src.mapper import map_product
            from src.writer import write_batch
            crawler = PhongVuCrawler()
            path = root / 'raw' / f'{category}.html'
            crawler.save_raw_html(crawler.fetch_page(CATEGORIES[category]['url']), path)
            products = [map_product(p) for p in parse_category_file(path)]
            write_batch(products, root / 'output')
            crawler.session.close()
        elif options.source == 'fptshop':
            os.environ['MAX_LOAD_MORE_CLICKS'] = str(options.pages - 1)
            from src.crawler import build_session, crawl_category, crawl_product_detail
            from src.parser import parse_product_detail_page, write_processed_data
            products = []
            with build_session() as session:
                for url in crawl_category(category, CATEGORIES[category]['url'], max_pages=options.pages,
                                          max_products=5, session=session, raw_dir=root / 'raw'):
                    html = crawl_product_detail(url, category, session=session, raw_dir=root / 'raw')
                    products.append(parse_product_detail_page(html, url, category))
            write_processed_data(products, root / 'output')
        else:
            from src.crawler import build_session, crawl_category
            from src.parser import export_products
            with build_session() as session:
                products = crawl_category(category, CATEGORIES[category]['url'], root / 'raw', session,
                                          max_pages=options.pages, max_products=5, delay=1)
            export_products(products, root / 'output')
        count = len(products)
finally:
    stop.set()
    sampler.join()
print(json.dumps({'source': options.source, 'variant': options.variant, 'page_limit': options.pages,
                  'records': count, 'peak_rss_mb': round(peak[0], 2),
                  'duration_s': round(time.monotonic() - started, 2), 'artifacts': str(root)}))
