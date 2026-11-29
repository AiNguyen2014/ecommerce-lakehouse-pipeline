import hashlib
import unittest
from pathlib import Path

from rag_document_crawl.extract import extract_page
from rag_document_crawl.normalize import content_hash, document_id, normalize_text


FIXTURE = Path(__file__).parents[1] / 'fixtures' / 'product_with_specs.html'


class ExtractionTests(unittest.TestCase):
    def test_extracts_spec_and_warranty_and_removes_navigation(self):
        docs = extract_page(FIXTURE.read_text(encoding='utf-8'),
                            product_name='Laptop test')
        self.assertEqual([d.document_type for d in docs], ['spec_sheet', 'warranty'])
        spec = docs[0].text
        self.assertIn('RAM: 8GB', spec)
        self.assertIn('không hỗ trợ nâng cấp thêm', spec)
        self.assertNotIn('Trang chủ', spec)
        self.assertIn('Bảo hành: 24 tháng', spec)
        self.assertIn('24 tháng kể từ ngày mua hàng', docs[1].text)

    def test_missing_sections_is_empty(self):
        self.assertEqual(extract_page('<html><body><h1>Product</h1><p>Hello</p></body></html>'), [])

    def test_normalize_and_hash(self):
        value = normalize_text('  Không   hỗ trợ\n nâng cấp  ')
        self.assertEqual(value, 'Không hỗ trợ nâng cấp')
        self.assertEqual(content_hash(value), hashlib.sha256(value.encode()).hexdigest())

    def test_document_id_is_stable_and_type_specific(self):
        url = 'https://Example.com/p/abc/?utm_source=x#fragment'
        self.assertEqual(document_id(url, 'spec_sheet'), document_id(url, 'spec_sheet'))
        self.assertNotEqual(document_id(url, 'spec_sheet'), document_id(url, 'warranty'))


if __name__ == '__main__':
    unittest.main()
