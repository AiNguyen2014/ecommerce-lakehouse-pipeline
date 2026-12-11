import json
import sys
import unittest
from datetime import datetime
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.mapper import STANDARD_FIELDS, map_product
from src.parser import _discount_percent
from src.writer import write_batch


class MapperTests(unittest.TestCase):
	def test_maps_to_exact_shared_schema(self) -> None:
		record = map_product(
			{
				"category": "laptop",
				"sku": "PV-001",
				"name": "Laptop test",
				"brand": "Example",
				"price": 1000000,
				"original_price": 1200000,
				"discount_percent": 16.7,
				"stock_quantity": 4,
				"specifications": {"RAM": "16GB"},
				"image_url": "https://example.test/image.jpg",
				"product_url": "https://phongvu.vn/p/test",
			}
		)

		self.assertEqual(list(record), STANDARD_FIELDS)
		self.assertEqual(set(record), set(STANDARD_FIELDS))
		self.assertEqual(record["item_id"], "PV-001")
		self.assertEqual(record["currency"], "VND")
		self.assertEqual(record["condition"], "New")
		self.assertEqual(record["buying_options"], ["FIXED_PRICE"])
		self.assertIsNone(record["description"])
		self.assertIsNone(record["review_count"])
		datetime.fromisoformat(record["crawler_at"])
		json.dumps(record["specifications"])

	def test_discount_percent_normalizes_signed_display_values(self) -> None:
		price = {"latestPrice": 24490000, "supplierRetailPrice": 36990000}
		self.assertEqual(_discount_percent("-34%", price), 34.0)
		self.assertEqual(_discount_percent("34%", price), 34.0)
		self.assertEqual(_discount_percent(None, price), 33.8)
		self.assertIsNone(_discount_percent("unknown", {}))

	def test_writer_creates_jsonl_csv_and_success_marker(self) -> None:
		output_dir = PROJECT_ROOT / "tests" / "tmp-output"
		try:
			record = map_product({"sku": "PV-002", "name": "Máy tính"})
			json_path, csv_path, success_path = write_batch([record], output_dir)
			self.assertTrue(json_path.exists())
			self.assertTrue(csv_path.exists())
			self.assertTrue(success_path.exists())
			self.assertEqual(len(json_path.read_text(encoding="utf-8").splitlines()), 1)
			self.assertTrue(csv_path.read_bytes().startswith(b"\xef\xbb\xbf"))
		finally:
			for path in output_dir.glob("*"):
				path.unlink()
			output_dir.rmdir()


if __name__ == "__main__":
	unittest.main()
