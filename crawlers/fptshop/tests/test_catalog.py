import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent)]


class CatalogTests(unittest.TestCase):
    def test_listing_contract_rejects_error_and_unknown_slug(self):
        from src.catalog import decode
        for data in ({'error':'blocked'}, {'validSlug':False,'items':[],'totalCount':0}):
            with self.assertRaises((KeyError, ValueError)):
                decode(data)
        self.assertEqual(decode({'items':[],'totalCount':0,'validSlug':True}), ([],0))

    def test_only_retailer_product_urls_are_accepted(self):
        from src.catalog import product_url
        self.assertEqual(product_url({'slug':'laptop/asus'}), 'https://fptshop.com.vn/laptop/asus')
        with self.assertRaises(ValueError):
            product_url({'slug':'https://example.com/leak'})
