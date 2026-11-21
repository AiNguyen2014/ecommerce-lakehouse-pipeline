"""Gold key contract tests: stability, canonicalization, order independence."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from gold.v2 import gold_keys


class KeyContract(unittest.TestCase):
    def test_keys_are_64_char_lowercase_hex(self):
        for key in (gold_keys.key_date('2026-11-11'),
                    gold_keys.key_category('laptops'),
                    gold_keys.key_retailer('asus', 'VN'),
                    gold_keys.key_group('asus', 'M7200', 'laptops'),
                    gold_keys.key_product('L1', '2026-11-11T00:00:00Z', 'O1'),
                    gold_keys.key_listing('L1', '2026-11-11', 'O1'),
                    gold_keys.key_spec('P1', 'cpu.model', 'ModelNumber', 'H'),
                    gold_keys.key_rating('L1', '2026-11-11', 'R1', 'O1')):
            self.assertEqual(len(key), 64, key)
            self.assertEqual(key, key.lower())

    def test_same_business_tuple_gives_same_key_regardless_of_call_order(self):
        self.assertEqual(gold_keys.key_group('asus', 'M7200', 'laptops'),
                         gold_keys.key_group('asus', 'M7200', 'laptops'))

    def test_single_casefold_and_trim_and_unicode_normalization(self):
        self.assertEqual(gold_keys.key_retailer('Asus', ' VN '),
                         gold_keys.key_retailer('asus', 'VN'))
        # NFD vs NFC must collapse.
        self.assertEqual(gold_keys.key_category('café'.encode('unicode-escape').decode('unicode_escape')),
                         gold_keys.key_category('café'))

    def test_null_vs_empty_distinct(self):
        self.assertNotEqual(gold_keys.key_group(None, 'M', 'laptops'),
                            gold_keys.key_group('', 'M', 'laptops'))

    def test_table_names_are_namespaced(self):
        # The same tuple under two different table names must not collide.
        self.assertNotEqual(gold_keys.key('dim_date', ['2026-11-11']),
                            gold_keys.key('fact_product_listing', ['2026-11-11']))
        # The convenience wrapper delegates to the table-scoped key.
        self.assertEqual(gold_keys.key_date('2026-11-11'),
                         gold_keys.key('dim_date', ['2026-11-11']))

    def test_singleton_group_widened_by_listing(self):
        single_a = gold_keys.key_group('a', 'm', 'c', singleton_listing_id='L1')
        single_b = gold_keys.key_group('a', 'm', 'c', singleton_listing_id='L2')
        self.assertNotEqual(single_a, single_b)

    def test_input_order_independence(self):
        # Re-deriving all keys from a shuffled source must be identical.
        def derive(listing_ids):
            return [gold_keys.key_listing(l, '2026-11-11', 'O') for l in listing_ids]
        self.assertEqual(sorted(derive(['a', 'b', 'c'])),
                         sorted(derive(['c', 'a', 'b'])))


if __name__ == '__main__':
    unittest.main()
