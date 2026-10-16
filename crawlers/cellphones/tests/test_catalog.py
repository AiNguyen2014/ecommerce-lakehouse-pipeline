import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent)]


class CatalogTests(unittest.TestCase):
    def test_null_terminal_requires_a_preceding_short_page_and_no_graphql_errors(self):
        from src.catalog import decode
        self.assertEqual(decode({'data':{'products':None}},previous_size=4),([],None))
        for previous in (0,20):
            with self.assertRaises(ValueError):
                decode({'data':{'products':None}},previous_size=previous)
        with self.assertRaises(ValueError):
            decode({'errors':[{'message':'blocked'}],'data':{'products':None}},previous_size=4)

    def test_category_id_is_read_as_json_literals_without_evaluating_script(self):
        from src.catalog import category_id
        html = '<script>window.__NUXT__=(function(a,b){x.category_id=b;return x;}(0,380));</script>'
        self.assertEqual(category_id(html), 380)
        with self.assertRaises(ValueError):
            category_id(html.replace('0,380', 'danger(),380'))

    def test_api_record_maps_existing_schema(self):
        from src.catalog import parse_item
        from src.mapper import map_product
        record = map_product(parse_item({'general':{'product_id':123,'name':'Laptop','url_path':'laptop.html',
                'manufacturer':'Asus','attributes':{'ram':'16GB'},'review':{'total_count':2}},
                'filterable':{'price':200,'special_price':150,'stock':0,'thumbnail':'/a/image.jpg'}}, 'laptop'))
        self.assertEqual(record['item_id'], 123)
        self.assertEqual(record['price'], 150)
        self.assertEqual(record['specifications']['ram'], '16GB')
        self.assertEqual(record['product_url'], 'https://cellphones.com.vn/laptop.html')
        self.assertEqual(record['image_url'],'https://cdn2.cellphones.com.vn/x/media/catalog/product/a/image.jpg')

    def test_api_product_can_be_enriched_by_existing_detail_parser(self):
        from src.catalog import parse_item
        from src.parser import parse_product_detail
        product = parse_item({'general':{'product_id':1,'name':'Micro','url_path':'micro.html'},
                             'filterable':{}}, 'recording_microphone')
        parse_product_detail('<h1>Micro</h1>', product)
        self.assertFalse(product['is_pre_order'])
        self.assertEqual(product['specifications'],{})

    def test_rich_api_catalog_does_not_require_detail_urls_to_still_exist(self):
        import tempfile
        from types import SimpleNamespace
        from unittest.mock import patch
        from src.catalog import run
        from common.runtime import RunContext
        from common.writer import StreamingWriter
        from common.queue import DiskQueue
        args = SimpleNamespace(category='laptop',batch_date='2026-10-16',run_id='probe',
            start_page=1,end_page=None,until_end=True,parse_only=False,timeout=25,max_retries=0,
            delay_ms=0,min_free_disk_gb=0,listing_only=False,enrich_details=False)
        item = {'general':{'product_id':1,'name':'Laptop','url_path':'gone.html',
                           'attributes':{'ram':'16GB'}}, 'filterable':{'price':100}}
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            with StreamingWriter(root/'output','laptop') as writer,DiskQueue(root/'queue.sqlite3') as queue:
                ctx=RunContext('cellphones',args,root,writer,queue,SimpleNamespace(check=lambda **kw:None))
                ctx.save_raw(ctx.raw_dir/'laptop/bootstrap.html',
                    '<script>window.__NUXT__=(function(a,b){x.category_id=b;return x;}(0,380));</script>')
                with patch('common.catalog.fetch_json',side_effect=[{'data':{'products':[item]}},{'data':{'products':[]}}]), \
                        patch('src.catalog.fetch_html',side_effect=AssertionError('No detail request expected')):
                    run(ctx)
                self.assertEqual(writer.count,1)
                self.assertEqual(ctx.catalog_end,'api_empty_page')
