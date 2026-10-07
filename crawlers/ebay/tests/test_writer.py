import csv
import json
import tempfile
import unittest
from pathlib import Path

from crawler.mapper import SCHEMA_FIELDS
from crawler.writer import write_batch


class WriterTests(unittest.TestCase):
    def test_writes_jsonl_and_csv_with_same_schema(self) -> None:
        record = {field: None for field in SCHEMA_FIELDS}
        record.update({"source": "ebay", "item_id": "item-1", "product_name": "USB drive"})

        with tempfile.TemporaryDirectory() as directory:
            jsonl_path, csv_path = write_batch(
                directory, "2026-10-07", "20261007T000000Z", "EBAY_US", [record]
            )

            self.assertTrue(jsonl_path.exists())
            self.assertTrue(csv_path.exists())
            json_record = json.loads(jsonl_path.read_text(encoding="utf-8").splitlines()[0])
            self.assertEqual(list(json_record), SCHEMA_FIELDS)
            with csv_path.open(encoding="utf-8-sig", newline="") as file_obj:
                rows = list(csv.DictReader(file_obj))
            self.assertEqual(rows[0]["item_id"], "item-1")
            self.assertEqual(list(rows[0]), SCHEMA_FIELDS)


if __name__ == "__main__":
    unittest.main()
