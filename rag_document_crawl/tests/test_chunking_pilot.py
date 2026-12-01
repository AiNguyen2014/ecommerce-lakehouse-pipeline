import unittest
from rag_document_crawl.chunking_pilot import chunk_document, lexical_benchmark
from rag_document_crawl.license_gate import check_operation, assert_pilot_allowed

class ChunkPilotTests(unittest.TestCase):
    def setUp(self):
        self.doc={'document_id':'d1','parent_document_id':'d1','product_key':'p1','document_type':'spec_sheet','document_scope':'product','content_hash':'h','source_name':'x','source_url':'u','batch_id':'b','text':'CPU: A\nRAM: 8 GB'}
    def test_chunks_preserve_offsets_and_metadata(self):
        chunks=chunk_document(self.doc,max_chars=10)
        self.assertTrue(chunks)
        self.assertEqual('CPU: A',chunks[0]['text'])
        self.assertEqual(chunks[0]['char_start'],0)
        self.assertEqual(chunks[0]['parent_document_id'],'d1')
        self.assertTrue(all(c['pilot_only'] and c['retrieval_status']=='quarantined' for c in chunks))
    def test_deterministic(self):
        self.assertEqual(chunk_document(self.doc),chunk_document(self.doc))
    def test_license_gate_fail_closed_and_pilot(self):
        self.assertFalse(check_operation({'license_status':'pending'},'chunk').allowed)
        self.assertTrue(assert_pilot_allowed({'license_status':'pending','pilot_only':True},'chunk').allowed)
    def test_lexical_benchmark(self):
        chunks=chunk_document(self.doc)
        result=lexical_benchmark([self.doc],{c['chunk_id']:c for c in chunks},max_queries=1)
        self.assertEqual(result['queries'],1)
        self.assertGreaterEqual(result['hit_at_k']['hit@1'],0)
