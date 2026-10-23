"""Tests for the shared 22-field output contract."""
import csv
import json
import sys
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.mapper import STANDARD_FIELDS, map_product
from src.writer import write_batch


class MapperTests(unittest.TestCase):
    def test_shared_sku_does_not_merge_distinct_product_pages(self):
        # Both of these live catalog cards exposed SKU VP1560FS1 on 2026-10-20.
        urls = ['https://hoanghamobile.com/man-hinh/vsp-vp1560fs1-15-6-inch-fhd-ips-62hz-5ms-chinh-hang',
                'https://hoanghamobile.com/man-hinh/vsp-vp1560fs1']
        records = [map_product({'sku': 'VP1560FS1', 'product_url': url}) for url in urls]
        self.assertNotEqual(records[0]['item_id'], records[1]['item_id'])

    def test_schema_and_source(self):
        record = map_product({"sku": "TEST-001", "name": "Máy tính",
                              "category": "laptop", "price": 12000000})
        self.assertEqual(len(STANDARD_FIELDS), 22)
        self.assertEqual(list(record), STANDARD_FIELDS)
        self.assertEqual(record["source"], "hoanghamobile")
        self.assertEqual(record["marketplace"], "VN")
        self.assertEqual(record["currency"], "VND")
        self.assertEqual(record["condition"], "New")
        self.assertEqual(record["buying_options"], ["FIXED_PRICE"])
        self.assertEqual(record["product_name"], "Máy tính")
        self.assertEqual(record["price"], 12000000)

    def test_item_id_priority(self):
        for product, expected in [
            ({"product_id": "P", "id": "I", "sku": "S"}, "P"),
            ({"id": "I", "sku": "S"}, "I"),
            ({"sku": "S"}, "S"),
            ({}, None),
        ]:
            with self.subTest(product=product):
                self.assertEqual(map_product(product)["item_id"], expected)

    def test_missing_values_and_zero(self):
        record = map_product({"name": "", "price": 0, "stock_quantity": 0,
                              "rating": 0, "review_count": 0})
        self.assertIsNone(record["product_name"])
        self.assertIsNone(record["description"])
        self.assertIsNone(record["original_price"])
        for field in ("price", "stock_quantity", "rating", "review_count"):
            self.assertEqual(record[field], 0)
        self.assertFalse(record["is_pre_order"])

    def test_timestamp_is_utc(self):
        timestamp = datetime(2026, 10, 10, 12, tzinfo=timezone(timedelta(hours=7)))
        record = map_product({}, fetched_at=timestamp)
        self.assertEqual(record["crawler_at"], "2026-10-10T05:00:00+00:00")
        naive = datetime(2026, 10, 10, 5)
        self.assertEqual(map_product({}, naive)["crawler_at"], record["crawler_at"])
        self.assertEqual(datetime.fromisoformat(map_product({})["crawler_at"]).utcoffset(),
                         timedelta(0))

    def test_writer_round_trip(self):
        records = [map_product({"name": "Máy tính", "sku": "TEST-001",
                                "specifications": {"RAM": "16GB"}}),
                   map_product({"name": "Màn hình", "sku": "TEST-002"})]
        with tempfile.TemporaryDirectory(dir=PROJECT_ROOT / "tests") as tmp:
            json_path, csv_path, success_path = write_batch(records, Path(tmp) / "batch")
            self.assertEqual(json_path.name, "products.json")
            self.assertEqual(csv_path.name, "products.csv")
            self.assertEqual(success_path.name, "_SUCCESS")
            self.assertTrue(success_path.exists())
            lines = json_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual([json.loads(line) for line in lines], records)
            self.assertTrue(csv_path.read_bytes().startswith(b"\xef\xbb\xbf"))
            with csv_path.open(encoding="utf-8-sig", newline="") as file:
                reader = csv.DictReader(file)
                rows = list(reader)
                self.assertEqual(reader.fieldnames, STANDARD_FIELDS)
            self.assertEqual(rows[0]["product_name"], "Máy tính")
            self.assertEqual(json.loads(rows[0]["specifications"]), {"RAM": "16GB"})
            self.assertEqual(json.loads(rows[0]["buying_options"]), ["FIXED_PRICE"])
            self.assertEqual(rows[1]["description"], "")

    def test_empty_batch(self):
        with tempfile.TemporaryDirectory(dir=PROJECT_ROOT / "tests") as tmp:
            json_path, csv_path, success_path = write_batch([], tmp)
            self.assertEqual(json_path.read_text(encoding="utf-8"), "")
            with csv_path.open(encoding="utf-8-sig", newline="") as file:
                self.assertEqual(list(csv.reader(file)), [STANDARD_FIELDS])
            self.assertTrue(success_path.exists())

    def test_failed_rewrite_removes_previous_success(self):
        with tempfile.TemporaryDirectory(dir=PROJECT_ROOT / "tests") as tmp:
            _, _, marker = write_batch([], tmp)
            with patch("src.writer.json.dumps", side_effect=TypeError("invalid record")):
                with self.assertRaises(TypeError):
                    write_batch([map_product({"name": "Test"})], tmp)
            self.assertFalse(marker.exists())


if __name__ == "__main__":
    unittest.main()
