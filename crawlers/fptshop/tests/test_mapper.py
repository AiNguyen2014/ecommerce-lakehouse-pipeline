import json
import sys
import unittest
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.mapper import STANDARD_FIELDS, map_product
from src.writer import write_batch


class MapperTests(unittest.TestCase):
    def test_maps_exact_schema_and_normalizes_discount(self) -> None:
        record = map_product({
            "category": "laptops",
            "sku": "FPT-001",
            "product_name": "Laptop test",
            "price": 9000000,
            "original_price": 10000000,
            "discount": "10%",
            "images": ["https://example.test/image.jpg"],
            "specifications": {"RAM": "16GB"},
        })
        self.assertEqual(list(record), STANDARD_FIELDS)
        self.assertEqual(record["item_id"], "FPT-001")
        self.assertEqual(record["discount_percent"], 10.0)
        self.assertEqual(record["currency"], "VND")
        self.assertEqual(record["condition"], "New")
        datetime.fromisoformat(record["crawler_at"])
        json.dumps(record["specifications"])

    def test_writer_creates_expected_files(self) -> None:
        output_dir = PROJECT_ROOT / "tests" / "tmp-output"
        try:
            write_batch([map_product({"sku": "FPT-002", "product_name": "May tinh"})], output_dir)
            self.assertTrue((output_dir / "products.json").exists())
            self.assertTrue((output_dir / "products.csv").exists())
            self.assertTrue((output_dir / "_SUCCESS").exists())
        finally:
            for path in output_dir.glob("*"):
                path.unlink()
            output_dir.rmdir()


if __name__ == "__main__":
    unittest.main()
