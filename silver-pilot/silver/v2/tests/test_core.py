import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from v2 import core


class AtomicContracts(unittest.TestCase):
    def test_dictionary_and_taxonomy_contract(self):
        config = core.load_config()
        self.assertEqual(len(config['units']), 72)
        self.assertEqual(len(config['taxonomy']['main_categories']), 9)
        self.assertEqual(len(config['taxonomy']['classification_rules']), 43)
        legacy = config['dictionary']['legacy_attribute_ids']
        self.assertEqual(len(legacy), 54)
        self.assertTrue(set(legacy) <= {a['attribute_id'] for a in config['dictionary']['attributes']})

    def test_installed_memory_kit_is_explicit_and_variant_safe(self):
        values = core.parse_atomic('installed_memory', '2 x 8GB DDR5', {'installed_kit_verified': True})
        self.assertEqual(values['memory.installed_capacity_gb'], (Decimal('16'), 'GB'))
        self.assertEqual(values['memory.module_count'], (2, 'count'))
        self.assertEqual(values['memory.capacity_per_module_gb'], (Decimal('8'), 'GB'))
        for raw in ['up to 32GB', '16GB / 32GB DDR5', '2 x 8GB DDR5 + 8GB', '16GiB DDR5']:
            with self.assertRaises(ValueError): core.parse_atomic('installed_memory', raw, {'installed_kit_verified': True})
        with self.assertRaises(ValueError): core.parse_atomic('installed_memory', '2 x 8GB DDR5', {})

    def test_storage_preserves_device_relationship(self):
        result = core.parse_atomic('storage_device', '512GB NVMe SSD', {'same_device_verified': True})
        self.assertEqual(result['storage.capacity_gb'], (Decimal('512'), 'GB'))
        self.assertEqual(result['storage.protocol'], ('NVMe', None))
        with self.assertRaises(ValueError): core.parse_atomic('storage_device', '512GB SSD / 1TB HDD', {'same_device_verified': True})

    def test_display_labels_and_units_are_not_guessed(self):
        self.assertEqual(core.parse_atomic('resolution', '1920 x 1080 pixels', {})['display.resolution_width_px'], (1920, 'pixel'))
        with self.assertRaises(ValueError): core.parse_atomic('resolution', '2K', {})
        with self.assertRaises(ValueError): core.parse_atomic('memory_rate', '3200 MHz', {'target_unit': 'MT/s'})

    def test_description_is_cleaned_and_raw_is_retained(self):
        config = core.load_config()
        raw = {
            'source': 's', 'marketplace': 'VN', 'category': 'x',
            'item_id': '1', 'brand': 'B', 'sku': 'S',
            'product_name': 'Product', 'original_price': None,
            'discount_percent': None, 'price': 1, 'currency': 'VND',
            'condition': 'New', 'stock_quantity': None,
            'specifications': {}, 'description': '<p>CPU: i5<br/>RAM: 16GB</p>',
            'rating': None, 'review_count': None, 'is_pre_order': None,
            'buying_options': None, 'image_url': None, 'product_url': None,
            'crawler_at': '2026-11-14T00:00:00Z',
        }
        descriptor = {'source': 's', 'category': 'x', 'schema_version': '1',
                      'file_id': 'f', 'sha256': 'h'}
        product, classification, issues, _, _ = core.normalize(raw, descriptor, config, 'obs')
        self.assertEqual(product['description'], 'CPU: i5\nRAM: 16GB')
        self.assertIn('/description', product['specifications']['unmapped'])
        self.assertEqual(product['category'], 'x')
        self.assertIsNone(classification['subcategory'])
        self.assertIn('taxonomy:UNKNOWN', issues)

    def test_null_specifications_preserve_description_evidence(self):
        config = core.load_config()
        raw = {
            'source': 'hoanghamobile', 'marketplace': 'VN', 'category': 'laptop',
            'item_id': '4964', 'brand': 'Mobell', 'sku': 'M1409A',
            'product_name': 'M-SMART MBOOK 1409A', 'original_price': 4990000,
            'discount_percent': Decimal('44.1'), 'price': 2790000, 'currency': 'VND',
            'condition': 'New', 'stock_quantity': None, 'specifications': None,
            'description': 'Laptop description', 'rating': Decimal('3.5'), 'review_count': None,
            'is_pre_order': False, 'buying_options': ['FIXED_PRICE'],
            'image_url': None, 'product_url': 'https://hoanghamobile.com/laptop/test',
            'crawler_at': '2026-12-08T00:00:00Z',
        }
        descriptor = {'source': 'hoanghamobile', 'category': 'laptop', 'schema_version': '1',
                      'file_id': 'f', 'sha256': 'h'}
        product, _, issues, _, _ = core.normalize(raw, descriptor, config, 'obs')
        self.assertNotIn("'NoneType' object is not subscriptable", issues)
        self.assertIsNone(product['specifications'])
        self.assertEqual(product['description'], 'Laptop description')

    def test_decimal_null_and_duplicate_keys(self):
        self.assertEqual(core.json_text(core.strict_json('{"x":0.000001,"y":null}')), '{"x":0.000001,"y":null}')
        with self.assertRaises(ValueError): core.strict_json('{"x":1,"x":2}')
        with self.assertRaises(ValueError): core.strict_json('{"x":NaN}')

    def test_numeric_hash_does_not_expand_exponents_or_conflate_types(self):
        self.assertEqual(core.hash_value(Decimal('1.000')),core.hash_value(1))
        self.assertNotEqual(core.hash_value('1'),core.hash_value(1))
        self.assertEqual(len(core.hash_value(Decimal('1e1000000'))),64)
        with self.assertRaises(ValueError): core.parse_atomic('resolution','1'*1024,{})

    def test_bundle_and_compatibility_are_not_monitor_predictions(self):
        config = core.load_config()
        raw = {'product_name': 'PC CPS văn phòng Intel i5 - Kèm màn hình',
               'specifications': {'CPU': 'Intel Core i5', 'Kích thước màn hình': '24 inches'}}
        prediction = core.classify(raw, config)
        self.assertNotEqual(prediction['subcategory'], 'monitors')
        raw['product_name'] = 'Giá treo màn hình hỗ trợ 32 inch'
        self.assertNotEqual(core.classify(raw, config)['subcategory'], 'monitors')

    def test_identity_requires_reviewed_policy(self):
        raw = {'source': 's', 'marketplace': 'VN', 'item_id': '123', 'sku': 'SKU', 'product_url': 'https://example.com/item'}
        self.assertEqual(core.identity(raw, [])['status'], 'REVIEW')
        self.assertEqual(core.identity(raw, [{'source':'s','marketplace':'VN','methods':['item_id'], 'evidence':'independent-id-contract','status':'VERIFIED'}])['status'], 'VERIFIED')


if __name__ == '__main__': unittest.main()
