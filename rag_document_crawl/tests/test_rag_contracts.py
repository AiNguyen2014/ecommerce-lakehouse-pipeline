import unittest
from rag_document_crawl.artifact_contracts import validate_license_manifest, validate_chunks, validate_vectors, validate_product_corpus
from rag_document_crawl.hybrid_retrieval import HybridRetriever
from rag_document_crawl.independent_benchmark import validate_queries, evaluate

class RagContractTests(unittest.TestCase):
    def manifest(self):
        return {'schema_version':'rag-license/v1','license_status':'approved','approval_reference':'ref','approved_at':'2026-01-01T00:00:00Z','approved_domains':['x'],'permitted_operations':{k:True for k in ('store_text','clean_text','chunk','embed','store_vector','cite_source','display_excerpt')},'activation_status':'not_activated','approved_for_embedding':0,'approved_for_active_retrieval':0}
    def row(self, **kw):
        r={'chunk_id':'c1','parent_document_id':'d1','document_id':'d1','product_key':'p1','document_type':'spec_sheet','document_scope':'product','content_hash':'x','source_name':'x','source_url':'https://x/p1','text':'CPU: X','char_start':0,'char_end':6,'license_status':'approved','retrieval_status':'quarantined'}; r.update(kw); return r
    def test_license_contract(self): self.assertEqual(validate_license_manifest(self.manifest()), [])
    def test_chunk_offset_and_quarantine(self):
        p={'document_id':'d1','product_key':'p1','source_name':'x','source_url':'https://x/p1','text':'CPU: X'}
        self.assertEqual(validate_chunks([self.row(content_hash='bad')], {'d1':p}), ['content_hash:c1'])
        self.assertIn('non_quarantined:c1', validate_chunks([self.row(retrieval_status='active')], {'d1':p}))
    def test_vectors_reject_mixed_models(self):
        a={'vector_id':'a','vector_dimension':2,'embedding_model':'m1','vector':{'0':1},'retrieval_status':'quarantined'}
        b={'vector_id':'b','vector_dimension':2,'embedding_model':'m2','vector':{'0':1},'retrieval_status':'quarantined'}
        self.assertIn('mixed_embedding_models', validate_vectors([a,b]))
    def test_corpus_excludes_warranty_and_shared(self):
        self.assertEqual(len(validate_product_corpus([{'document_id':'w','document_type':'warranty'}])), 1)
    def test_independent_labels_required(self):
        q={'query_id':'q1','query_text':'máy','acceptable_document_ids':['d1'],'query_type':'natural','difficulty':'hard','relevant_scope':'product','label_source':'human_review'}
        self.assertEqual(validate_queries([q]), [])

class HybridTests(unittest.TestCase):
    def rows(self):
        base={'document_type':'spec_sheet','document_scope':'product','license_status':'approved','retrieval_status':'quarantined','source_url':'https://x'}
        return [{**base,'document_id':'d1','chunk_id':'c1','product_key':'p1','title':'Laptop ABC-123','text':'RAM 16 GB'}, {**base,'document_id':'d2','chunk_id':'c2','product_key':'p2','title':'Laptop ABC-999','text':'RAM 8 GB'}, {**base,'document_id':'w','chunk_id':'cw','product_key':'p1','document_type':'warranty','document_scope':'policy','title':'Warranty','text':'2 years'}]
    def test_filters_and_provenance(self):
        result=HybridRetriever(self.rows()).search('ABC-123', product_key='p1')
        self.assertEqual([r['document_id'] for r in result], ['d1'])
        self.assertEqual(result[0]['source_url'], 'https://x')
    def test_empty_active_index_is_safe(self): self.assertEqual(HybridRetriever(self.rows()).search('ABC-123', active_only=True), [])
