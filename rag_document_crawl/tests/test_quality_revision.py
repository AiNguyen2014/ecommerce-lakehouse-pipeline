import unittest
from rag_document_crawl.quality_revision import identity_validation

class QualityRevisionTests(unittest.TestCase):
    def test_matching_model_token(self):
        r=identity_validation({'title':'Laptop Asus G5 2024','source_url':'https://x.vn/laptop-asus-g5-2024'})
        self.assertEqual(r['mapping_validation'],'matched')
    def test_conflict_is_uncertain_not_hard_pass(self):
        r=identity_validation({'title':'Laptop Asus G5','source_url':'https://x.vn/laptop-asus-g4'})
        self.assertEqual(r['mapping_validation'],'uncertain')
    def test_missing_tokens_is_uncertain(self):
        r=identity_validation({'title':'Laptop','source_url':'https://x.vn/laptop'})
        self.assertEqual(r['mapping_validation'],'uncertain')
