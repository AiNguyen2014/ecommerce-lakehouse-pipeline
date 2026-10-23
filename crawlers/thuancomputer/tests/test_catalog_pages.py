"""Full catalog pagination regressions from duplicate-only retailer pages."""
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent)]

from common.runtime import RunContext
from common.queue import DiskQueue
from common.writer import StreamingWriter
from src.pipeline import run


def page(identifier, number, following=None):
    html = f'''<div class="products"><div class="product-small product post-{identifier}">
        <div class="product-title"><a href="https://thuancomputer.com/product-{identifier}/">Product</a></div>
        </div></div><nav class="woocommerce-pagination"><span class="page-number current">{number}</span>'''
    if following:
        html += f'<a class="next page-number" href="https://thuancomputer.com/case-pc/page/{following}/">Next</a>'
    return html + '</nav>'


class CatalogPaginationTests(unittest.TestCase):
    def crawl(self, bodies):
        from config.categories import CATEGORIES
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = SimpleNamespace(category='computer_cases', batch_date='2026-10-20', run_id='regression',
                start_page=1, end_page=None, until_end=True, parse_only=False, timeout=25,
                max_retries=0, delay_ms=0, min_free_disk_gb=0, listing_only=True, max_products=0)
            with StreamingWriter(root/'output', args.category) as writer, DiskQueue(root/'queue.db') as queue:
                ctx = RunContext('thuancomputer', args, root, writer, queue, SimpleNamespace(check=lambda **kw: None))
                with patch('src.pipeline.fetch_html', side_effect=bodies) as fetch:
                    run(ctx)
                return writer.count, ctx.catalog_end, fetch.call_args_list

    def test_duplicate_only_middle_and_last_pages_do_not_truncate_the_catalog(self):
        count, terminal, calls = self.crawl([page(1, 1, 2), page(1, 2, 3), page(2, 3, 4), page(2, 4)])
        self.assertEqual(count, 2)
        self.assertEqual(terminal, 'html_no_next_link')
        self.assertEqual(len(calls), 4)
        self.assertTrue(all('orderby=date' in call.args[0] for call in calls))

    def test_repeated_navigation_link_still_fails(self):
        with self.assertRaisesRegex(ValueError, 'cycle|Pagination'):
            self.crawl([page(1, 1, 2), page(1, 2, 2)])

    def test_wrong_current_page_is_not_accepted_as_progress(self):
        with self.assertRaisesRegex(ValueError, 'page|Page'):
            self.crawl([page(1, 1, 2), page(1, 1)])
