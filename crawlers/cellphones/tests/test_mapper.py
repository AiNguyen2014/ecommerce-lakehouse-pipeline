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
    def test_maps_exact_schema_and_sku_fallback(self) -> None:
        record = map_product({
            "category": "laptop",
            "sku": "CP-001",
            "name": "Laptop test",
            "price": 12000000,
            "specifications": {"RAM": "16GB"},
        })
        self.assertEqual(list(record), STANDARD_FIELDS)
        self.assertEqual(record["item_id"], "CP-001")
        self.assertEqual(record["currency"], "VND")
        self.assertEqual(record["condition"], "New")
        self.assertEqual(record["buying_options"], ["FIXED_PRICE"])
        datetime.fromisoformat(record["crawler_at"])
        json.dumps(record["specifications"])

    def test_writer_creates_expected_files(self) -> None:
        output_dir = PROJECT_ROOT / "tests" / "tmp-output"
        try:
            write_batch([map_product({"sku": "CP-002", "name": "Máy tính"})], output_dir)
            self.assertTrue((output_dir / "products.json").exists())
            self.assertTrue((output_dir / "products.csv").exists())
            self.assertTrue((output_dir / "_SUCCESS").exists())
            self.assertEqual(len((output_dir / "products.json").read_text(encoding="utf-8").splitlines()), 1)
        finally:
            for path in output_dir.glob("*"):
                path.unlink()
            output_dir.rmdir()


if __name__ == "__main__":
    unittest.main()
