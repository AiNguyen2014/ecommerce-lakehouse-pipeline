"""Offline deterministic hybrid retrieval baseline; never activates production retrieval."""
from __future__ import annotations
from .chunking_pilot import _BM25, _tokenize
from .embedding_pilot import vectorize, cosine, tok


def _norm(values):
    hi=max(values, default=0.0)
    return [v/hi if hi else 0.0 for v in values]

class HybridRetriever:
    def __init__(self, rows, *, lexical_weight=0.6, vector_weight=0.4):
        self.rows=list(rows); self.lexical_weight=lexical_weight; self.vector_weight=vector_weight
        self._corpus=[_tokenize((r.get('title') or '')+' '+(r.get('text') or '')) for r in self.rows]
        self._bm25=_BM25(self._corpus)
        self._vectors,self._vocab=vectorize(self.rows)

    def search(self, query, *, product_key=None, category_code=None, document_scope='product', active_only=False, limit=5):
        eligible=[]
        for i,r in enumerate(self.rows):
            if product_key and r.get('product_key') != product_key: continue
            if category_code and r.get('category_code') != category_code: continue
            if document_scope and r.get('document_scope') != document_scope: continue
            if r.get('document_type') != 'spec_sheet': continue
            if r.get('license_status') != 'approved': continue
            if active_only and r.get('retrieval_status') != 'active': continue
            if not active_only and r.get('retrieval_status') != 'quarantined': continue
            eligible.append(i)
        lexical=dict(self._bm25.score(_tokenize(query)))
        qv={str(self._vocab[t]):1.0 for t in tok(query) if t in self._vocab}
        import math
        n=math.sqrt(sum(v*v for v in qv.values())) or 1.0
        qv={k:v/n for k,v in qv.items()}
        vector={i:cosine(qv,self._vectors[i]) for i in eligible}
        li=_norm([lexical.get(i,0.0) for i in eligible]); vi=_norm([vector.get(i,0.0) for i in eligible])
        ranked=[]
        for i,l,v in zip(eligible,li,vi):
            ranked.append((self.lexical_weight*l+self.vector_weight*v,i,l,v))
        ranked.sort(key=lambda x:(-x[0], self.rows[x[1]].get('chunk_id') or self.rows[x[1]].get('document_id') or ''))
        return [{**self.rows[i], 'lexical_score':round(l,12), 'vector_score':round(v,12), 'hybrid_score':round(s,12)} for s,i,l,v in ranked[:limit]]
