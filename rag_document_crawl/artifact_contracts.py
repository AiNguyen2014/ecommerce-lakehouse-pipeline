"""Fail-closed validation for RAG chunks, vectors, and corpus boundaries."""
from __future__ import annotations
import hashlib, math
from collections import Counter


def validate_license_manifest(manifest: dict) -> list[str]:
    errors = []
    if manifest.get('schema_version') != 'rag-license/v1': errors.append('schema_version')
    for key in ('approval_reference', 'approved_at'):
        if not manifest.get(key): errors.append(key)
    if manifest.get('license_status') != 'approved': errors.append('license_status')
    if manifest.get('activation_status') != 'not_activated': errors.append('activation_status')
    if manifest.get('approved_for_embedding', 0) != 0: errors.append('approved_for_embedding')
    if manifest.get('approved_for_active_retrieval', 0) != 0: errors.append('approved_for_active_retrieval')
    if not manifest.get('approved_domains'): errors.append('approved_domains')
    required = {'store_text','clean_text','chunk','embed','store_vector','cite_source','display_excerpt'}
    if set((manifest.get('permitted_operations') or {})) != required: errors.append('permitted_operations')
    if not all(manifest.get('permitted_operations', {}).get(k) is True for k in required): errors.append('permitted_operations_values')
    return errors


def validate_chunks(chunks: list[dict], parents: dict[str, dict] | None = None) -> list[str]:
    errors=[]; seen=set(); parents=parents or {}
    for c in chunks:
        cid=c.get('chunk_id')
        if not cid or cid in seen: errors.append(f'duplicate_or_missing_chunk:{cid}'); seen.add(cid); continue
        seen.add(cid)
        if not c.get('parent_document_id'): errors.append(f'missing_parent:{cid}')
        if c.get('retrieval_status') != 'quarantined': errors.append(f'non_quarantined:{cid}')
        if c.get('license_status') != 'approved': errors.append(f'unapproved_license:{cid}')
        if c.get('document_type') != 'spec_sheet' or c.get('document_scope') not in {'product','product_claim'}: errors.append(f'non_product_scope:{cid}')
        if c.get('char_start', -1) >= c.get('char_end', 0): errors.append(f'bad_offsets:{cid}')
        p=parents.get(c.get('parent_document_id'))
        if p:
            text=p.get('text',''); start,end=c['char_start'],c['char_end']
            if text[start:end] != c.get('text'): errors.append(f'offset_reconstruction:{cid}')
            expected=hashlib.sha256(text.encode()).hexdigest()
            if c.get('content_hash') and c['content_hash'] != expected: errors.append(f'content_hash:{cid}')
            for field in ('product_key','source_name','source_url'):
                if c.get(field) != p.get(field): errors.append(f'provenance_{field}:{cid}')
    return errors


def validate_vectors(rows: list[dict]) -> list[str]:
    errors=[]; dims={r.get('vector_dimension') for r in rows}; models={r.get('embedding_model') for r in rows}
    if len(dims)>1: errors.append('mixed_vector_dimensions')
    if len(models)>1: errors.append('mixed_embedding_models')
    for r in rows:
        v=r.get('vector') or {}
        if r.get('retrieval_status') != 'quarantined': errors.append(f'non_quarantined_vector:{r.get("vector_id")}')
        if any(not math.isfinite(float(x)) for x in v.values()): errors.append(f'non_finite_vector:{r.get("vector_id")}')
        if r.get('vector_dimension') != (max([int(k) for k in v], default=-1)+1 if v else r.get('vector_dimension')) and v:
            # Sparse vectors may omit dimensions; only reject impossible indices.
            if max(int(k) for k in v) >= r.get('vector_dimension', 0): errors.append(f'vector_index:{r.get("vector_id")}')
    return errors


def validate_product_corpus(rows: list[dict]) -> list[str]:
    errors=[]
    for r in rows:
        if r.get('document_type') in {'warranty','warranty_claim','policy'}: errors.append(f'excluded_document_type:{r.get("document_id")}')
        if r.get('duplicate_hash_scope') not in (None,'product_specific'): errors.append(f'shared_content:{r.get("document_id")}')
        if r.get('mapping_validation') not in (None,'matched'): errors.append(f'uncertain_mapping:{r.get("document_id")}')
    return errors
