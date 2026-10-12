import sys
import tempfile
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.http import listing_pages, run_http
from common.queue import DiskQueue


class PageRangeTests(unittest.TestCase):
    def test_real_link_traversal_skips_bootstrap_output_and_deduplicates_on_disk(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            emitted, fetched, finished = [], [], []
            args = types.SimpleNamespace(category='laptop', start_page=2, end_page=3,
                                         timeout=30, max_retries=3, delay_ms=0, parse_only=False,
                                         listing_only=True, max_products=0)
            with DiskQueue(root / 'queue.sqlite3') as queue:
                ctx = types.SimpleNamespace(args=args, raw_dir=root / 'raw', queue=queue,
                                            writer=types.SimpleNamespace(count=0), items_seen=0)
                ctx.check = lambda *a: None
                ctx.finish_page = lambda page: finished.append(page)
                def save(path, content):
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(content, encoding='utf-8')
                    return path
                ctx.save_raw = save
                def emit(record):
                    emitted.append(record)
                    ctx.writer.count += 1
                ctx.emit = emit
                def fetch(url, *a, **kw):
                    fetched.append(url)
                    return url.rsplit('/', 1)[-1]
                def parse(html, category, url):
                    return [{'product_url': f'item-{html}'}, {'product_url': 'shared'}]
                def next_page(html, url):
                    return f'https://fixture.test/{int(html)+1}'
                pages = listing_pages(ctx, None, 'https://fixture.test/1', fetch, parse, next_page)
                run_http(ctx, None, pages, lambda *a: None, lambda record: record)
                self.assertEqual([p['product_url'] for p in emitted], ['item-2', 'shared', 'item-3'])
                self.assertEqual(fetched, [f'https://fixture.test/{i}' for i in (1, 2, 3)])
                self.assertEqual(finished, [1, 2, 3])
                self.assertEqual(ctx.items_seen, 4)
