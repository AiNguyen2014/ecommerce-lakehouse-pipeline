"""Deterministic AI handoff sample of product-specific spec chunks.

Team AI requested a 100-200 sample of product-specific spec chunks with a
stable schema and manifest so they can build LocalChunkRepository and
search_product_documents offline. This module selects exactly 200 chunks
from the licensed chunk batch, balancing the four approved domains,
preserving all provenance and keeping every row quarantined.

No production database, vector store, or activation occurs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
SOURCE_CHUNKS = _REPO_ROOT / 'data/rag_document_crawl/batch=rag-retailer-evidence-licensed-chunks-v1-20261129/chunks.jsonl'
TARGET = 200
REQUIRED = (
    'chunk_id', 'parent_document_id', 'document_id', 'product_key',
    'document_type', 'document_scope', 'content_hash', 'source_name',
    'source_url', 'text', 'title', 'chunk_index', 'char_start', 'char_end',
    'license_status', 'retrieval_status',
)

SCHEMA = {
    'schema_version': 'ai-handoff-chunk/v1',
    'description': 'Stable schema for a product-specific spec chunk handed from DE to Team AI for offline lexical retrieval.',
    'record_fields': {
        'chunk_id': {'type': 'string', 'stable': True, 'doc': 'Deterministic chunk ID from the DE pipeline. Primary key for LocalChunkRepository.'},
        'parent_document_id': {'type': 'string', 'doc': 'Document that produced this chunk (spec sheet).'},
        'document_id': {'type': 'string', 'doc': 'Document identifier.'},
        'product_key': {'type': 'string', 'doc': 'Deterministic product ownership key. Two chunks share it only if they belong to the same product.'},
        'document_type': {'type': 'string', 'doc': 'Always "spec_sheet" in this handoff sample.'},
        'document_scope': {'type': 'string', 'doc': 'Always "product" in this handoff sample (product-specific).'},
        'content_hash': {'type': 'string', 'doc': 'SHA-256 of the normalized document text.'},
        'source_name': {'type': 'string', 'doc': 'Approved source domain.'},
        'source_url': {'type': 'string', 'doc': 'Canonical source URL for provenance/citation.'},
        'text': {'type': 'string', 'doc': 'Clean, normalized chunk text.'},
        'title': {'type': 'string', 'doc': 'Product title.'},
        'chunk_index': {'type': 'integer', 'doc': 'Zero-based position of the chunk within its parent document.'},
        'char_start': {'type': 'integer', 'doc': 'Start offset of the chunk within the parent document text.'},
        'char_end': {'type': 'integer', 'doc': 'End offset (exclusive) of the chunk within the parent document text.'},
        'license_status': {'type': 'string', 'doc': '"approved" for the four listed domains; stored text may be quoted/cited.'},
        'retrieval_status': {'type': 'string', 'doc': '"quarantined" - sample is not active retrieval; activation is a separate decision.'},
        'gold_snapshot_id': {'type': 'integer', 'nullable': True, 'doc': 'Gold snapshot provenance.'},
        'product_snapshot_id': {'type': 'integer', 'nullable': True, 'doc': 'Product snapshot provenance.'},
        'approved_domains': {'type': 'array[string]', 'doc': 'The four licensed domains.'},
        'permitted_operations': {'type': 'object', 'doc': 'License-permitted operations (store_text, clean_text, chunk, embed, store_vector, cite_source, display_excerpt).'},
    },
    'invariants': [
        'document_type == "spec_sheet"',
        'document_scope == "product"',
        'duplicate_scope == "product_specific" or unique content hash',
        'license_status == "approved"',
        'retrieval_status == "quarantined"',
        'char_start < char_end and text matches the corresponding slice of the parent document',
    ],
}


def _select_domain_balanced(rows: list[dict], target: int) -> list[dict]:
    by_domain: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_domain[r['source_name']].append(r)
    for ds in by_domain.values():
        ds.sort(key=lambda x: x['chunk_id'])
    domains = sorted(by_domain)
    n = len(domains)
    per = [target // n + (1 if i < target % n else 0) for i in range(n)]
    picked: list[dict] = []
    for i, d in enumerate(domains):
        picked.extend(by_domain[d][:per[i]])
    # top up from any domain if a domain had fewer rows
    if len(picked) < target:
        have = {p['chunk_id'] for p in picked}
        for d in domains:
            for r in by_domain[d]:
                if len(picked) >= target:
                    break
                if r['chunk_id'] not in have:
                    picked.append(r)
                    have.add(r['chunk_id'])
    picked.sort(key=lambda x: x['chunk_id'])
    return picked[:target]


def build(source: Path, out: Path, handoff_batch_id: str) -> dict:
    source = Path(source)
    if not source.is_absolute():
        source = _REPO_ROOT / source
    out = Path(out) if Path(out).is_absolute() else _REPO_ROOT / Path(out)
    rows = [json.loads(x) for x in Path(source).read_text(encoding='utf-8').splitlines() if x.strip()]
    for r in rows:
        for k in REQUIRED:
            if k not in r:
                raise SystemExit(f'handoff sample blocked: missing field {k} on {r.get("chunk_id")}')
        if r['document_type'] != 'spec_sheet' or r['document_scope'] != 'product':
            raise SystemExit(f'handoff sample blocked: non-product-spec row {r["chunk_id"]}')
        if r['license_status'] != 'approved' or r['retrieval_status'] != 'quarantined':
            raise SystemExit(f'handoff sample blocked: license/retrieval not eligible {r["chunk_id"]}')
        if r['char_start'] >= r['char_end']:
            raise SystemExit(f'handoff sample blocked: bad offsets {r["chunk_id"]}')
    sample = _select_domain_balanced(rows, TARGET)
    if len(sample) != TARGET:
        raise SystemExit(f'handoff sample blocked: could not reach {TARGET} rows, got {len(sample)}')
    out.mkdir(parents=True, exist_ok=True)
    with open(out / 'chunks.jsonl', 'w', encoding='utf-8') as f:
        for r in sample:
            r = dict(r)
            r['handoff_batch_id'] = handoff_batch_id
            r['handoff_sample'] = True
            f.write(json.dumps(r, ensure_ascii=False, sort_keys=True) + '\n')

    domain_counts = Counter(r['source_name'] for r in sample)
    manifest = {
        'handoff_batch_id': handoff_batch_id,
        'source_batch': 'rag-retailer-evidence-licensed-chunks-v1-20261129',
        'schema_version': 'ai-handoff-chunk/v1',
        'record_count': len(sample),
        'domain_counts': dict(domain_counts),
        'unique_product_keys': len({r['product_key'] for r in sample}),
        'document_type': 'spec_sheet',
        'document_scope': 'product',
        'license_status': 'approved',
        'retrieval_status': 'quarantined',
        'activation_status': 'not_activated',
        'selection_policy': 'deterministic; domain-balanced, sorted by chunk_id',
        'primary_file': 'chunks.jsonl',
        'purpose': 'Sample for Team AI to build LocalChunkRepository and offline lexical search_product_documents. Not a production import.',
        'limitations': [
            'No production DB import; adapter/database/vector store decided after the Agent flow works.',
            'retrieval_status remains quarantined; activation is a separate decision.',
            'Sample is a handoff copy; the source licensed chunk batch stays immutable.',
        ],
    }
    (out / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    (out / 'reconciliation.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    (out / 'schema.json').write_text(json.dumps(SCHEMA, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    (out / 'README.md').write_text(
        f'# AI handoff sample ({handoff_batch_id})\n\n'
        f'{TARGET} product-specific spec chunks, domain-balanced, quarantine-only.\n\n'
        'Files: `chunks.jsonl` (primary), `schema.json`, `manifest.json`, '
        '`reconciliation.json`.\n\n'
        'Intended use: Team AI builds `LocalChunkRepository` over `chunks.jsonl`, '
        'wires `search_product_documents` into the Agent, tests lexical retrieval '
        'offline, and checks product ownership / provenance / missing evidence. '
        'Adapter, database, and vector store are decided after the Agent flow runs.\n',
        encoding='utf-8')
    (out / '_SUCCESS').write_text(json.dumps(
        {'handoff_batch_id': handoff_batch_id,
         'completed_at': datetime.now(timezone.utc).isoformat()}) + '\n', encoding='utf-8')
    return manifest


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument('--source', default=str(SOURCE_CHUNKS))
    p.add_argument('--out', required=True)
    p.add_argument('--handoff-batch-id', required=True)
    a = p.parse_args()
    print(json.dumps(build(Path(a.source), a.out, a.handoff_batch_id), ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
