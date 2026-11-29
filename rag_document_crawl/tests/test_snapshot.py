import unittest

from rag_document_crawl.snapshot import select_products


class SnapshotTests(unittest.TestCase):
    def test_current_product_only_and_deterministic_category_limits(self):
        frames = {
            'gold_snapshot_id': 'g1', 'source_snapshot_id': 2,
            'dim_product': [
                {'product_key': 'b', 'category_code': 'laptop', 'is_current': True,
                 'product_url': 'https://shop.test/b'},
                {'product_key': 'a', 'category_code': 'laptop', 'is_current': True,
                 'product_url': 'https://shop.test/a'},
                {'product_key': 'c', 'category_code': 'laptop', 'is_current': False,
                 'product_url': 'https://shop.test/c'},
                {'product_key': 'd', 'category_code': 'desktop_computers', 'is_current': True,
                 'product_url': 'https://shop.test/d'},
            ],
        }
        rows = select_products(frames, laptop_limit=1, desktop_limit=1)
        self.assertEqual([r['product_key'] for r in rows], ['a', 'd'])
        self.assertEqual([r['input_status'] for r in rows], ['ready', 'ready'])

    def test_bad_url_is_retained_as_input_status(self):
        frames = {'dim_product': [{'product_key': 'a', 'category_code': 'laptop',
                                   'is_current': True, 'product_url': 'not-url'}]}
        row = select_products(frames, laptop_limit=1, desktop_limit=0)[0]
        self.assertEqual(row['input_status'], 'invalid_product_url')


if __name__ == '__main__':
    unittest.main()
