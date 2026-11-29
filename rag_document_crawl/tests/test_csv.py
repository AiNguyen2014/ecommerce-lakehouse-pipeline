import csv
import tempfile
import unittest
from pathlib import Path

from rag_document_crawl.csv_export import CSV_FIELDS, write_review_csv


class CsvTests(unittest.TestCase):
    def test_review_projection_has_stable_header_and_preview(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'review.csv'
            write_review_csv([{'document_id': 'd1', 'product_key': 'p1',
                               'text': 'a,b\nnot a fact', 'mapping_status': 'matched'}], path,
                             preview_chars=5)
            with path.open(encoding='utf-8-sig', newline='') as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(list(rows[0]), CSV_FIELDS)
            self.assertEqual(rows[0]['text_preview'], 'a,b\nn')
            self.assertEqual(rows[0]['text_length'], '14')


if __name__ == '__main__':
    unittest.main()
