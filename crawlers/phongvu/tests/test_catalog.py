import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent)]


class CatalogTests(unittest.TestCase):
    def test_discovery_api_record_uses_existing_mapper(self):
        from src.catalog import parse_item
        from src.mapper import map_product
        row = map_product(parse_item({'sku':'123','productId':456,'name':'Laptop', 'brandName':'Asus',
                'canonical':'laptop-asus--s123', 'latestPrice':'15000000','supplierRetailPrice':'16000000',
                'shortDescription':'RAM 16GB', 'sellable':True}, 'laptop'))
        self.assertEqual(row['item_id'], '123')
        self.assertEqual(row['specifications']['parent_product_id'],456)
        self.assertEqual(row['price'], 15000000)
        self.assertEqual(row['product_url'], 'https://phongvu.vn/laptop-asus--s123')
        self.assertIsNone(row['stock_quantity'])

    def test_discovery_errors_are_not_empty_catalogs(self):
        from src.catalog import decode
        with self.assertRaises(ValueError):
            decode({'code':500,'data':{'products':[], 'total':0}})

    def test_variants_sharing_canonical_url_remain_distinct(self):
        from src.catalog import parse_item
        from src.mapper import map_product
        parent = {'productId':456,'name':'Laptop','canonical':'macbook--p456'}
        a = map_product(parse_item(parent | {'sku':'red'},'laptop'))
        b = map_product(parse_item(parent | {'sku':'blue'},'laptop'))
        self.assertEqual(a['product_url'],b['product_url'])
        self.assertNotEqual(a['item_id'],b['item_id'])
