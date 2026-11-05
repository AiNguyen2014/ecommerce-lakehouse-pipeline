"""Rating values must keep their decimal point.

Regression guard for the "4.9 -> 49" bug: a star-rating magnitude passed
through the VND price normalizer had its decimal point eaten ("1.234.567"
style thousands-separator handling), producing 49 out of "4.9".
"""
import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.mapper import map_product
from src.parser import _parse_rating


class ParserRatingTests(unittest.TestCase):
    def test_parse_rating_preserves_decimal(self) -> None:
        self.assertEqual(_parse_rating("4.9"), 4.9)
        self.assertEqual(_parse_rating("4.9/5"), 4.9)
        self.assertEqual(_parse_rating("5"), 5.0)
        self.assertEqual(_parse_rating(4.5), 4.5)
        self.assertEqual(_parse_rating(4), 4.0)
        self.assertEqual(_parse_rating("4,5"), 4.5)          # comma decimal (VN locale)
        self.assertEqual(_parse_rating("Đánh giá 4.9 sao"), 4.9)
        self.assertIsNone(_parse_rating(None))
        self.assertIsNone(_parse_rating("chưa có đánh giá"))


class MapperRatingTests(unittest.TestCase):
    def test_mapper_rating_string_keeps_decimal(self) -> None:
        record = map_product({"category": "cameras", "sku": "FPT-49",
                              "product_name": "Flycam DJI", "rating": "4.9"})
        self.assertEqual(record["rating"], 4.9, record["rating"])

    def test_mapper_rating_json_number_passthrough(self) -> None:
        record = map_product({"sku": "FPT-49b", "product_name": "x", "rating": 4.9})
        self.assertEqual(record["rating"], 4.9)

    def test_mapper_rating_absent_is_none(self) -> None:
        record = map_product({"sku": "FPT-49c", "product_name": "x"})
        self.assertIsNone(record["rating"])

    def test_mapper_price_still_uses_thousands_separator(self) -> None:
        record = map_product({"sku": "FPT-P", "product_name": "x", "price": "26.490.000"})
        self.assertEqual(record["price"], 26490000)


if __name__ == "__main__":
    unittest.main()
