"""Build quarantined Batch A (official candidates) and Batch B (retailer curation).
Never modifies the source batch. All outputs are deterministic JSON/JSONL.
"""
from __future__ import annotations
import hashlib, json, re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from .warranty_classifier import classify_warranty_document

_OFFICIAL_RE = re.compile(r'(manual|user.?guide|hướng.?dẫn|datasheet|data.?sheet|specification|official.?spec|compatib|tương.?thích|upgrade|nâng.?cấp)', re.I)


def _read_jsonl(p):
    return [json.loads(x) for x in p.read_text(encoding='utf-8').splitlines() if x.strip()]


def _write_jsonl(rows, p):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(''.join(json.dumps(r, ensure_ascii=False, sort_keys=True)+'\n' for r in rows), encoding='utf-8')


def _base(doc, batch_id, scope, dtype, reason):
    return {**doc, 'batch_id': batch_id, 'document_type': dtype,
            'document_scope': scope, 'mapping_method': 'source_url_deterministic_pending_review',
            'canonical_url': doc.get('source_url'), 'mime_type': doc.get('mime_type', 'text/html'),
            'retrieval_status': 'quarantined', 'retrieval_status_reason': reason,
            'license_status': 'pending', 'source_document_id': doc.get('document_id'),
            'parent_document_id': doc.get('document_id'), 'gold_snapshot_id': doc.get('product_snapshot_id'),
            'source_snapshot_id': doc.get('source_snapshot_id'), 'observed_at': doc.get('fetched_at')}


def build_retailer_batch(source: Path, out: Path, batch_id: str) -> dict:
    manifest = json.loads((source/'manifest.json').read_text(encoding='utf-8'))
    docs = _read_jsonl(source/'documents.jsonl')
    rows=[]
    groups=Counter()
    for d in docs:
        if d['document_type']=='spec_sheet':
            rows.append(_base(d,batch_id,'product_claim','spec_sheet','awaiting_ai_quality_review'))
            groups['spec_sheet_candidate'] += 1
        elif d['document_type']=='warranty':
            cls=classify_warranty_document(d); groups[cls.group]+=1
            if cls.group=='claim_dominant':
                r=_base(d,batch_id,'product_claim','warranty_claim','awaiting_ai_claim_review')
                r['claim_segments']=cls.usable_claim_segments; rows.append(r)
    rows.sort(key=lambda r:r.get('document_id',''))
    _write_jsonl(rows,out/'documents.jsonl')
    (out/'documents.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    dup=Counter(r.get('content_hash') for r in rows)
    report={'batch_id':batch_id,'source_batch_id':manifest['batch_id'],'input_documents':len(docs),'output_documents':len(rows),'document_types':dict(Counter(r['document_type'] for r in rows)),'scope_counts':dict(Counter(r['document_scope'] for r in rows)),'warranty_groups':dict(groups),'duplicate_document_ids':len(rows)-len({r['document_id'] for r in rows}),'duplicate_hash_groups':sum(1 for n in dup.values() if n>1),'unique_content_hashes':len(dup),'retrieval_status':{'quarantined':len(rows)},'license_status':'pending','exclusions':'promotion_only, mixed, policy_only, insufficient_evidence warranty records excluded'}
    (out/'reconciliation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'manifest.json').write_text(json.dumps({'schema_version':1,**report,'source_manifest':manifest.get('batch_id')},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'README.md').write_text(f'# Retailer evidence curated candidate\n\nBatch `{batch_id}` is quarantine-only. It contains {len(rows)} candidates: {report["document_types"]}. License remains pending; no chunking, embedding, or active retrieval has been performed. Source batch `{manifest["batch_id"]}` is immutable.\n',encoding='utf-8')
    (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8')
    return report


def build_official_batch(source: Path, out: Path, batch_id: str) -> dict:
    manifest=json.loads((source/'manifest.json').read_text(encoding='utf-8'))
    docs=_read_jsonl(source/'documents.jsonl')
    candidates=[]; outcomes=Counter()
    # Only explicit official-document signals are admitted; retailer spec pages are not official docs.
    for d in docs:
        text=(d.get('text') or '')+' '+(d.get('source_url') or '')+' '+(d.get('title') or '')
        if _OFFICIAL_RE.search(text) and d.get('source_name','') not in {'www.phucanh.vn','thuancomputer.com','cellphones.com.vn','hoanghamobile.com'}:
            dtype='official_spec' if re.search(r'datasheet|specification',text,re.I) else 'manual'
            candidates.append(_base(d,batch_id,'product',''+dtype,'awaiting_official_source_review'))
        else: outcomes['not_explicit_official'] += 1
    candidates.sort(key=lambda r:r.get('document_id',''))
    _write_jsonl(candidates,out/'documents.jsonl')
    (out/'documents.json').write_text(json.dumps(candidates,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    report={'batch_id':batch_id,'source_batch_id':manifest['batch_id'],'input_documents':len(docs),'output_documents':len(candidates),'document_types':dict(Counter(r['document_type'] for r in candidates)),'outcomes':dict(outcomes),'retrieval_status':{'quarantined':len(candidates)},'license_status':'pending','limitations':'No explicit allowlisted official document links were fetched; retailer product-page text is not promoted as official.'}
    (out/'reconciliation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'manifest.json').write_text(json.dumps({'schema_version':1,**report},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'README.md').write_text(f'# Official document candidates\n\nBatch `{batch_id}` contains {len(candidates)} explicit official-document candidates. No arbitrary URLs were guessed and retailer pages were not relabeled as official. All output is quarantine-only; license pending.\n',encoding='utf-8')
    (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8')
    return report
