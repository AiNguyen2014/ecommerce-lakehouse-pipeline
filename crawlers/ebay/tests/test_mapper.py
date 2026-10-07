import json
import unittest
from pathlib import Path

from crawler.mapper import SCHEMA_FIELDS, map_item

FIXTURES = Path(__file__).parent / "fixtures"


class MapperTests(unittest.TestCase):
    def test_maps_detail_payload_to_exact_schema(self) -> None:
        raw = json.loads((FIXTURES / "detail_full.json").read_text(encoding="utf-8"))
        record = map_item(raw, "EBAY_US", "laptop", "2026-10-07T00:00:00+00:00")
        self.assertEqual(list(record), SCHEMA_FIELDS)
        self.assertEqual(record["price"], "799.99")
        self.assertEqual(record["original_price"], "999.99")
        self.assertEqual(json.loads(record["specifications"]), raw["localizedAspects"])
        self.assertIsNone(record["rating"])
        self.assertFalse(record["is_pre_order"])

    def test_missing_values_are_null_not_empty(self) -> None:
        raw = json.loads((FIXTURES / "detail_minimal.json").read_text(encoding="utf-8"))
        record = map_item(raw, "EBAY_DE", "computer")
        for field in ("brand", "sku", "original_price", "discount_percent", "stock_quantity", "specifications", "description", "image_url"):
            self.assertIsNone(record[field])
        self.assertEqual(set(record), set(SCHEMA_FIELDS))


if __name__ == "__main__":
    unittest.main()
