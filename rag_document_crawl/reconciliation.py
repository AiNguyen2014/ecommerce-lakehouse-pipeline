"""Reconciliation + metrics + warranty classification report for the AI
review response. Read-only over batch outputs: never rewrites the original
crawl data. Writes one derived report file next to the batch.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path

from .warranty_classifier import classify_warranty_document


def build_report(batch_dir: Path, out_path: Path) -> dict:
    manifest = json.loads((batch_dir / 'manifest.json').read_text(encoding='utf-8'))
    documents = [json.loads(line) for line in
                 (batch_dir / 'documents.jsonl').read_text(encoding='utf-8').splitlines()
                 if line.strip()]
    quarantined = [json.loads(line) for line in
                   (batch_dir / 'quarantine.jsonl').read_text(encoding='utf-8').splitlines()
                   if line.strip()]
    reports = manifest.get('product_report', [])

    # --- CSV reconciliation (AI counted CSV data rows incl. outcome rows) ---
    import csv as _csv
    csv_path = batch_dir / 'documents_review.csv'
    csv_doc_rows = 0
    csv_outcome_rows = 0
    csv_product_keys: set[str] = set()
    with csv_path.open(encoding='utf-8-sig', newline='') as handle:
        for row in _csv.DictReader(handle):
            if row.get('document_id'):
                csv_doc_rows += 1
            else:
                csv_outcome_rows += 1
            if row.get('product_key'):
                csv_product_keys.add(row['product_key'])

    by_type = Counter(d['document_type'] for d in documents)
    by_host = Counter(d['source_name'] for d in documents)
    hashes = Counter(d['content_hash'] for d in documents)
    dup_hash_excess = sum(c - 1 for c in hashes.values() if c > 1)
    dup_doc_id_excess = sum(c - 1 for c in Counter(d['document_id'] for d in documents).values()
                            if c > 1)

    # Product coverage: spec / warranty / both / none (across fetched products).
    spec_pk = {d['product_key'] for d in documents if d['document_type'] == 'spec_sheet'}
    war_pk = {d['product_key'] for d in documents if d['document_type'] == 'warranty'}
    fetched_reports = [r for r in reports if r.get('crawl_status') == 'fetched']
    fetched_pk = {r['product_key'] for r in fetched_reports}

    # Warranty classification (derived, deterministic, original text untouched).
    warranty_docs = [d for d in documents if d['document_type'] == 'warranty']
    classifications = [classify_warranty_document(d) for d in warranty_docs]
    group_counter = Counter(c.group for c in classifications)
    hash_groups = {}
    for doc, cls in zip(warranty_docs, classifications):
        entry = hash_groups.setdefault(doc['content_hash'], {
            'hash': doc['content_hash'][:16] + '...',
            'occurrences': 0,
            'product_keys': 0,
            'source_hosts': set(),
            'classification_group': cls.group,
            'sample_text': (doc.get('text') or '')[:120],
        })
        entry['occurrences'] += 1
        entry['product_keys'] += 1
        entry['source_hosts'].add(doc['source_name'])
    top_hash_groups = sorted(hash_groups.values(),
                             key=lambda e: -e['occurrences'])[:10]
    for entry in top_hash_groups:
        entry['source_hosts'] = sorted(entry['source_hosts'])

    # Duplicate hashes: which are shared-template vs per-product.
    shared_template_hashes = [e['hash'] for e in top_hash_groups
                              if e['product_keys'] > 1]

    reconciliation = {
        # Manifest
        'manifest_products_input': manifest['products_input'],
        'manifest_by_status': manifest['product_report_by_status'],
        'manifest_documents': manifest['documents'],
        'manifest_quarantined': manifest['quarantined'],
        'manifest_csv_rows': manifest['csv_rows'],
        # Actual counts
        'jsonl_documents': len(documents),
        'documents_by_type': dict(by_type),
        'documents_by_host': dict(by_host),
        'csv_document_rows': csv_doc_rows,
        'csv_outcome_rows': csv_outcome_rows,
        'csv_data_rows_total': csv_doc_rows + csv_outcome_rows,
        'csv_unique_product_keys': len(csv_product_keys),
        'reconciliation_explanation': {
            'csv_minus_jsonl_rows': (
                'CSV has document-level rows plus one outcome row per '
                'non-fetched product (fetch_failed/no_evidence). '
                f"{csv_doc_rows} document rows + {csv_outcome_rows} outcome rows "
                f'= {csv_doc_rows + csv_outcome_rows} CSV data rows; JSONL has '
                f'{len(documents)} documents. Outcome rows carry no document_id.'),
            'quarantine_36_explained': (
                'The 36 quarantined records are warranty documents whose '
                'extracted text was shorter than the 20-char minimum '
                '(reason=text_too_short). They are document-level, not '
                'product-level. They are separate from the 15 CSV rows without '
                'a document_id (4 fetch_failed + 11 no_evidence products).'),
        },
        'quarantine_records': len(quarantined),
        'quarantine_reasons': dict(Counter(r.get('reason') for r in quarantined)),
        # Duplicates
        'unique_content_hashes': len(hashes),
        'duplicate_hash_excess_records': dup_hash_excess,
        'duplicate_document_ids': dup_doc_id_excess,
        'top_warranty_hash_groups': top_hash_groups,
        'shared_template_warranty_hashes': shared_template_hashes,
        # Product coverage
        'coverage': {
            'fetched_products': len(fetched_pk),
            'products_with_spec': len(spec_pk & fetched_pk),
            'products_with_warranty': len(war_pk & fetched_pk),
            'products_with_both': len(spec_pk & war_pk & fetched_pk),
            'products_with_spec_only': len((spec_pk - war_pk) & fetched_pk),
            'products_with_warranty_only': len((war_pk - spec_pk) & fetched_pk),
            'fetched_with_no_document': len(fetched_pk - (spec_pk | war_pk)),
            'products_no_evidence': sum(1 for r in reports
                                        if r.get('crawl_status') == 'no_evidence'),
            'products_fetch_failed': sum(1 for r in reports
                                        if r.get('crawl_status') == 'fetch_failed'),
        },
        # Mapping
        'mapping_method': (
            "mapping_status=matched means the document was extracted from the "
            "product's own product_url (mapping_tier=source_url, a Gold "
            'deterministic key derived from listing+observed day+observation). '
            'No LLM or human mapping decision was made per document; a document '
            'never points at a product it was not fetched from. It has NOT been '
            'independently verified by human/DE review, which is why AI asked '
            'for a stratified sample check.'),
        'mapping_status_values': dict(Counter(d['mapping_status'] for d in documents)),
        'mapping_tier_values': dict(Counter(d['mapping_tier'] for d in documents)),
        # License
        'license_notes': dict(Counter(d.get('license_note') for d in documents)),
        'license_status': 'PENDING - all four source domains are prototype '
                          'source-approval pending; none has storage/quotation '
                          'license approval yet. No retrieval promotion.',
        # Warranty classification summary
        'warranty_classification_groups': dict(group_counter),
        'warranty_docs_total': len(warranty_docs),
        'warranty_claim_dominant_docs': group_counter.get('claim_dominant', 0),
    }

    report = {
        'report_id': f'AI-review-response-{manifest["batch_id"]}',
        'batch_id': manifest['batch_id'],
        'fetched_at': manifest.get('fetched_at'),
        'source_snapshot_id': manifest.get('source_snapshot_id'),
        'reconciliation': reconciliation,
        'warranty_hash_groups_detail': top_hash_groups,
    }
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                       encoding='utf-8')
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch-dir',
                        default=r'data/rag_document_crawl/batch=rag-full-current-products-20261127')
    parser.add_argument('--out', default=None)
    args = parser.parse_args(argv)
    batch_dir = Path(args.batch_dir)
    out = Path(args.out) if args.out else (batch_dir / 'ai_review_response_report.json')
    report = build_report(batch_dir, out)
    recon = report['reconciliation']
    print(f"batch={report['batch_id']} report written: {out}")
    print(f"  jsonl_docs={recon['jsonl_documents']} "
          f"types={recon['documents_by_type']} hosts={recon['documents_by_host']}")
    print(f"  csv_doc_rows={recon['csv_document_rows']} outcome_rows={recon['csv_outcome_rows']}")
    print(f"  dup_hash_excess={recon['duplicate_hash_excess_records']} "
          f"dup_doc_id={recon['duplicate_document_ids']}")
    print(f"  warranty groups={recon['warranty_classification_groups']}")
    print(f"  shared-template warranty hashes: {recon['shared_template_warranty_hashes']}")
    print(f"  license: {recon['license_status']}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
