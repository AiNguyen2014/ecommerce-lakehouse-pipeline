import unittest
from rag_document_crawl.embedding_pilot import vectorize,cosine
from rag_document_crawl.license_gate import check_operation
class EmbeddingPilotTests(unittest.TestCase):
 def test_deterministic_normalized_vectors(self):
  d=[{'title':'A B','text':'CPU 8GB'},{'title':'C','text':'GPU'}]
  a,v=vectorize(d); b,w=vectorize(d); self.assertEqual(a,b); self.assertEqual(v,w); self.assertAlmostEqual(sum(x*x for x in a[0].values()),1,5)
 def test_cosine(self): self.assertGreater(cosine({'1':1},{'1':1}),cosine({'1':1},{'2':1}))
 def test_gate_requires_approval(self): self.assertFalse(check_operation({'license_status':'pending'},'embed').allowed)
