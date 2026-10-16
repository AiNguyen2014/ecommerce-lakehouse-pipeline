import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


class CatalogTests(unittest.TestCase):
    def context(self, directory):
        ctx = types.SimpleNamespace(raw_dir=Path(directory),
            args=types.SimpleNamespace(category='laptop', start_page=1, end_page=None, until_end=True,
                parse_only=False, timeout=10, max_retries=0), completed=False)
        ctx.check = ctx.before_request = lambda: None
        ctx.mark_catalog_end = lambda reason: setattr(ctx, 'completed', reason)
        def save(path, text):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding='utf-8')
        ctx.save_raw = save
        return ctx

    def test_full_iteration_requires_empty_terminal_page_and_reuses_raw(self):
        from common.catalog import api_pages
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.context(directory)
            values = [{'items':[{'id':1}]}, {'items':[{'id':2}]}, {'items':[]}]
            with patch('common.catalog.fetch_json', side_effect=values) as fetch:
                pages = list(api_pages(ctx, None, lambda n: ('https://fixture.test/api', {'page':n}),
                                       lambda d: (d['items'], None)))
                self.assertEqual(len(pages), 2)
                self.assertEqual(fetch.call_count, 3)
                self.assertTrue(ctx.completed)
            ctx.args.parse_only = True
            self.assertEqual(len(list(api_pages(ctx,None,lambda n: ('unused',{}),lambda d:(d['items'],None)))), 2)

    def test_error_or_missing_items_cannot_be_treated_as_empty(self):
        from common.catalog import api_pages
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.context(directory)
            with patch('common.catalog.fetch_json', return_value={'error':'blocked'}), self.assertRaises(KeyError):
                list(api_pages(ctx,None,lambda n:('url',{}),lambda d:(d['items'],None)))
            self.assertFalse(ctx.completed)

    def test_changing_totals_do_not_publish_full_catalog(self):
        from common.catalog import api_pages
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.context(directory)
            with patch('common.catalog.fetch_json',side_effect=[{'items':[1],'total':3},{'items':[2],'total':4}]), self.assertRaises(ValueError):
                list(api_pages(ctx,None,lambda n:('url',{}),lambda d:(d['items'],d['total'])))
            self.assertFalse(ctx.completed)

    def test_declared_total_is_terminal_without_requesting_an_out_of_range_page(self):
        from common.catalog import api_pages
        with tempfile.TemporaryDirectory() as directory:
            ctx = self.context(directory)
            with patch('common.catalog.fetch_json',side_effect=[{'items':[1],'total':2},{'items':[2],'total':2}]) as fetch:
                self.assertEqual(len(list(api_pages(ctx,None,lambda n:('url',{}),lambda d:(d['items'],d['total'])))),2)
                self.assertEqual(fetch.call_count,2)
                self.assertEqual(ctx.completed,'api_declared_total')
