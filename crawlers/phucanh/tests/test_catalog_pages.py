import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT),str(ROOT.parent)]


class CatalogPageTests(unittest.TestCase):
    def context(self, root):
        from common.queue import DiskQueue
        ctx = types.SimpleNamespace(args=types.SimpleNamespace(start_page=1,end_page=None,category='laptop',
                until_end=True,parse_only=False), raw_dir=Path(root), completed=False)
        ctx.queue = DiskQueue(Path(root) / 'queue.sqlite3')
        self.addCleanup(ctx.queue.close)
        ctx.check = lambda: None
        ctx.mark_catalog_end = lambda reason: setattr(ctx,'completed',reason)
        def save(path,body):
            path.parent.mkdir(parents=True,exist_ok=True)
            path.write_text(body,encoding='utf-8')
        ctx.save_raw = save
        return ctx

    def test_total_counts_are_verified_before_grouped_api_completion(self):
        from src.pipeline import api_pages
        root = self.enterContext(tempfile.TemporaryDirectory())
        ctx=self.context(root)
        items = [{'id': str(number), 'productName': f'Laptop {number}',
                  'productUrl': f'/laptop-{number}.html'} for number in range(31)]
        data=[{'total':31,'list':items[:30]},{'total':31,'list':items[30:]}]
        with patch('src.pipeline.fetch_html',side_effect=[json.dumps(d) for d in data]):
            self.assertEqual([len(items) for _,items in api_pages(ctx,None,"const CATEGORY_ID = '228';",{})],[30,1])
        self.assertEqual(ctx.expected_catalog_count,31)
        self.assertTrue(ctx.completed)

    def test_missing_or_truncated_api_is_not_an_empty_catalog(self):
        from src.pipeline import api_pages
        item = {'id': '1', 'productName': 'Laptop', 'productUrl': '/laptop.html'}
        for payload in ({'error':'blocked'},{'total':2,'list':[item]}):
            with self.subTest(payload=payload):
                root = self.enterContext(tempfile.TemporaryDirectory())
                ctx=self.context(root)
                with patch('src.pipeline.fetch_html',return_value=json.dumps(payload)), self.assertRaises(ValueError):
                    list(api_pages(ctx,None,"const CATEGORY_ID = '228';",{}))
                self.assertFalse(ctx.completed)

    def test_full_category_uses_api_instead_of_promotional_html_blocks(self):
        from src.pipeline import run
        item=json.loads((ROOT/'tests/fixtures/api.json').read_text(encoding='utf-8'))['list'][0]
        with self.subTest(category='laptop'):
            root = self.enterContext(tempfile.TemporaryDirectory())
            ctx=self.context(root)
            ctx.args.timeout,ctx.args.max_retries,ctx.args.delay_ms=25,0,0
            ctx.args.listing_only,ctx.args.max_products=True,0
            ctx.items_seen=0
            emitted=[]
            ctx.writer=types.SimpleNamespace(count=0)
            def emit(record):
                emitted.append(record)
                ctx.writer.count+=1
            ctx.emit=emit
            ctx.finish_page=lambda number:None
            with patch('src.pipeline.fetch_html',side_effect=["<div>Promotional products</div><script>const CATEGORY_ID = '228';</script>",
                       json.dumps({'total':1,'list':[item]})]),patch('src.pipeline.parse_listing',side_effect=AssertionError('Not a full catalog')):
                run(ctx)
            self.assertEqual(len(emitted),1)
            self.assertEqual(ctx.expected_catalog_count,1)
            self.assertTrue(ctx.completed)
