"""Quarantine-only deterministic chunking pilot + lexical BM25 benchmark.

This module is explicitly non-production. It reads the curated-v1 candidate
documents, chunks them deterministically (overlap 0), and runs a standard-
library BM25 lexical benchmark over the chunks. No vector index, embedding or
active retrieval is produced; every output keeps ``retrieval_status=
quarantined`` and ``license_status=pending``.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from .license_gate import assert_pilot_allowed

_TOKEN_RE = re.compile(r'\w+', re.UNICODE)


def _tokenize(text: str) -> list[str]:
    return _TOKEN_RE.findall((text or '').lower())


def _chunk_id(document_id: str, chunk_index: int) -> str:
    digest = hashlib.sha256(f'{document_id}#chunk#{chunk_index}'.encode('utf-8')).hexdigest()
    return f'chunk-{digest[:24]}'


def _line_offsets(text: str) -> list[int]:
    offsets: list[int] = []
    start = 0
    for line in text.split('\n'):
        offsets.append(start)
        start += len(line) + 1
    return offsets


def chunk_document(doc: dict, max_chars: int = 1200) -> list[dict]:
    """Deterministically chunk a document's text into bounded line groups.

    Overlap is 0. ``char_start``/``char_end`` are offsets into the original
    text. No text is invented: chunks are exact line ranges of the source.
    """
    text = doc.get('text') or ''
    if not text.strip():
        return []
    lines = text.split('\n')
    offsets = _line_offsets(text)
    chunks: list[dict] = []
    i = 0
    idx = 0
    doc_id = doc.get('document_id') or ''
    while i < len(lines):
        cur_start = offsets[i]
        buf: list[str] = []
        end = cur_start
        while i < len(lines):
            off, line = offsets[i], lines[i]
            lend = off + len(line)
            if buf and (lend - cur_start) > max_chars:
                break
            buf.append(line)
            end = lend
            i += 1
        chunk_text = '\n'.join(buf)
        chunks.append({
            'chunk_id': _chunk_id(doc_id, idx),
            'parent_document_id': doc.get('parent_document_id') or doc_id,
            'document_id': doc_id,
            'product_key': doc.get('product_key'),
            'document_type': doc.get('document_type'),
            'title': doc.get('title'),
            'document_scope': doc.get('document_scope'),
            'content_hash': doc.get('content_hash'),
            'source_name': doc.get('source_name'),
            'source_url': doc.get('source_url'),
            'batch_id': doc.get('batch_id'),
            'gold_snapshot_id': doc.get('gold_snapshot_id'),
            'chunk_index': idx,
            'char_start': cur_start,
            'char_end': end,
            'text': chunk_text,
            'retrieval_status': 'quarantined',
            'license_status': doc.get('license_status', 'pending'),
            'approved_domains': doc.get('approved_domains', []),
            'permitted_operations': doc.get('permitted_operations', {}),
            'license_approval_reference': doc.get('license_approval_reference'),
            'license_approved_at': doc.get('license_approved_at'),
            'pilot_only': True,
        })
        idx += 1
    return chunks


# ---------------------------------------------------------------------------
# Lexical BM25 benchmark (standard library only, no external service)
# ---------------------------------------------------------------------------

class _BM25:
    def __init__(self, corpus: list[list[str]], k1: float = 1.5, b: float = 0.75):
        self.k1 = k1
        self.b = b
        self.doc_freqs = [Counter(doc) for doc in corpus]
        self.doc_lens = [len(d) for d in corpus]
        self.n = len(corpus)
        self.avgdl = (sum(self.doc_lens) / self.n) if self.n else 0.0
        self.df: Counter = Counter()
        for cf in self.doc_freqs:
            for term in cf:
                self.df[term] += 1

    def _idf(self, term: str) -> float:
        if term not in self.df or self.n == 0:
            return 0.0
        return math.log(1.0 + (self.n - self.df[term] + 0.5) / (self.df[term] + 0.5))

    def score(self, query: list[str]) -> list[tuple[int, float]]:
        out: list[tuple[int, float]] = []
        for i, cf in enumerate(self.doc_freqs):
            s = 0.0
            dl = self.doc_lens[i] or 1
            for term in query:
                tf = cf.get(term, 0)
                if not tf:
                    continue
                idf = self._idf(term)
                denom = tf + self.k1 * (1 - self.b + self.b * dl / (self.avgdl or 1))
                s += idf * (tf * (self.k1 + 1)) / (tf + denom)
            out.append((i, s))
        out.sort(key=lambda pair: (-pair[1], pair[0]))
        return out


def lexical_benchmark(documents: list[dict], chunk_map: dict, k_list=(1, 3, 5),
                      max_queries: int = 200) -> dict:
    """Run a deterministic lexical benchmark.

    For each of up to ``max_queries`` documents (taken in sorted order), the
    document's own title is used as the query and the expected hit is that
    document. The index is built over the pilot chunks, so results test
    lexical retrieval on the chunked corpus.
    """
    chunk_ids = list(chunk_map)
    corpus = [_tokenize((chunk_map[c].get('title') or '') + ' ' + chunk_map[c].get('text', '')) for c in chunk_ids]
    bm25 = _BM25(corpus) if chunk_ids else None
    expected_chunk = {d.get('document_id'): d for d in documents}
    sample = sorted(expected_chunk, key=lambda x: x)[:max_queries]
    hits = Counter()
    examples = []
    total = len(sample)
    for doc_id in sample:
        doc = expected_chunk[doc_id]
        query = _tokenize(doc.get('title') or doc.get('product_name') or '')
        if not query or bm25 is None:
            continue
        ranked = bm25.score(query)
        top_chunks = [chunk_map[chunk_ids[cid]] for cid, score in ranked[:max(k_list)]
                      if score > 0]
        top_ids = [c['parent_document_id'] for c in top_chunks]
        for k in k_list:
            if doc_id in top_ids[:k]:
                hits[k] += 1
        if len(examples) < 10:
            examples.append({
                'document_id': doc_id,
                'query': (doc.get('title') or '')[:120],
                'expected': doc_id,
                'top1': top_ids[0] if top_ids else None,
                'top1_hit': bool(top_ids and top_ids[0] == doc_id),
            })
    results = {
        'benchmark': 'lexical_bm25_pilot',
        'corpus_kind': 'quarantine_pilot_chunks',
        'queries': total,
        'indexed_chunks': len(chunk_ids),
        'k_list': list(k_list),
        'hit_at_k': {f'hit@{k}': hits.get(k, 0) / total if total else 0.0 for k in k_list},
        'examples': examples,
        'note': 'Lexical benchmark only; not a relevance or retrieval-quality '
                'certification. All records remain quarantined.',
    }
    return results


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(x) for x in path.read_text(encoding='utf-8').splitlines() if x.strip()]


def _write_jsonl(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(json.dumps(r, ensure_ascii=False, sort_keys=True) + '\n'
                            for r in rows), encoding='utf-8')


def build(source: str, out: str, batch_id: str, max_chars: int = 1200,
          max_queries: int = 200) -> dict:
    source = Path(source)
    out = Path(out)
    docs = _read_jsonl(source / 'documents.jsonl')
    manifest = json.loads((source / 'manifest.json').read_text(encoding='utf-8'))
    manifest = dict(manifest)
    manifest['pilot_only'] = True

    decision = assert_pilot_allowed(manifest, 'chunk')
    if not decision.allowed:
        raise SystemExit(f'chunking pilot blocked by license gate: {decision.reason}')

    chunks: list[dict] = []
    for doc in docs:
        chunks.extend(chunk_document(doc, max_chars=max_chars))
    chunks.sort(key=lambda c: c['chunk_id'])
    chunk_map = {c['chunk_id']: c for c in chunks}
    _write_jsonl(chunks, out / 'chunks.jsonl')
    (out / 'chunks.json').write_text(json.dumps(chunks, ensure_ascii=False, indent=2) + '\n',
                                     encoding='utf-8')

    bench = lexical_benchmark(docs, chunk_map, max_queries=max_queries)

    report = {
        'batch_id': batch_id,
        'source_batch_id': manifest.get('batch_id'),
        'pilot_only': True,
        'license_gate': {
            'operation': 'chunk',
            'allowed': decision.allowed,
            'reason': decision.reason,
        },
        'input_documents': len(docs),
        'chunks': len(chunks),
        'chunks_per_document': {
            'min': min((len([1 for c in chunks if c['document_id'] == d['document_id']]) for d in docs[:1]), default=0),
        },
        'retrieval_status': {'quarantined': len(chunks)},
        'license_status': manifest.get('license_status', 'pending'),
        'approved_domains': manifest.get('approved_domains', []),
        'permitted_operations': manifest.get('permitted_operations', {}),
        'license_approval_reference': manifest.get('approval_reference') or manifest.get('license_approval_reference'),
        'approved_for_active_retrieval': 0,
        'approved_for_embedding': 0,
        'lexical_benchmark': bench,
        'limitations': [
            'Quarantine-only pilot; not a production index.',
            'No embedding or vector store was created.',
            'Lexical scores are a benchmark, not a relevance certification.',
            'Active retrieval remains blocked until a separate activation decision.',
        ],
    }
    out.mkdir(parents=True, exist_ok=True)
    (out / 'manifest.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                                       encoding='utf-8')
    (out / 'reconciliation.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                                             encoding='utf-8')
    (out / 'lexical_benchmark.json').write_text(json.dumps(bench, ensure_ascii=False, indent=2) + '\n',
                                                encoding='utf-8')
    (out / 'README.md').write_text(
        f'# Chunking pilot ({batch_id})\n\n'
        f'{len(docs)} curated-v1 documents -> {len(chunks)} deterministic chunks '
        f'(overlap 0, max_chars={max_chars}). Lexical BM25 benchmark: '
        f"{bench['hit_at_k']} over {bench['queries']} queries.\n\n"
        'All chunks are quarantine-only. No embedding, vector index, or active '
        'retrieval was produced; license approval is recorded; retrieval remains quarantined.\n',
        encoding='utf-8')
    (out / '_SUCCESS').write_text(json.dumps(
        {'batch_id': batch_id, 'completed_at': datetime.now(timezone.utc).isoformat()}) + '\n',
        encoding='utf-8')
    return report


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument('--source', required=True)
    p.add_argument('--out', required=True)
    p.add_argument('--batch-id', required=True)
    p.add_argument('--max-chars', type=int, default=1200)
    p.add_argument('--max-queries', type=int, default=200)
    a = p.parse_args()
    print(json.dumps(build(a.source, a.out, a.batch_id, a.max_chars, a.max_queries),
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
