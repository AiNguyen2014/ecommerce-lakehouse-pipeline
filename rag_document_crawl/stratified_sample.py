"""Deterministic stratified sample + warranty candidate list for AI review.

Reads a finalized batch (documents.jsonl + manifest.json + quarantine) and
writes a review package next to it (never modifies batch outputs):

* ``spec_sheet_stratified_sample.jsonl`` - flat-N sample of spec sheets,
  stratified by (source_name, category_code), evenly spaced within each stratum
  in product_key order, so every stratum with data is represented.
* ``warranty_claim_dominant_candidates.jsonl`` - warranty documents the
  deterministic classifier marked ``claim_dominant`` (clean claim evidence),
  with the claim segments quoted verbatim.
* ``sample_manifest.json`` - exact allocation rules, per-stratum counts and a
  hash of the sample file, so the sample is reproducible.
* ``AI_REVIEW_SAMPLE_README.md`` - short cover note for the AI team.

Pure and read-only over the batch. No LLM, no rewriting of document text.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

from .warranty_classifier import classify_warranty_document

DEFAULT_FLOOR = 2  # every stratum with >=2 docs contributes at least 2


def _tier_key(doc: dict, category_by_pk: dict[str, str]) -> tuple[str, str]:
    host = doc.get('source_name') or ''
    category = category_by_pk.get(doc.get('product_key') or '', 'unknown')
    return (host, category)


def _even_indices(size: int, n: int) -> list[int]:
    """Deterministic evenly-spaced indices into a size-N list (n <= N)."""
    if n <= 0:
        return []
    if n == 1:
        return [0]
    return [round(i * (size - 1) / (n - 1)) for i in range(n)]


def allocate(total: int, tiers: dict[tuple, list[dict]],
             floor: int) -> dict[tuple, int]:
    """Allocate `total` slots across tiers proportionally (largest-remainder),
    with `floor` for tiers that have enough docs. Deterministic: ties break
    on (largest remainder, key order)."""
    sizes = {k: len(v) for k, v in tiers.items()}
    universe = sum(sizes.values())
    alloc = {k: min(total * s // universe, s) for k, s in sizes.items()}
    for k, s in sizes.items():
        if s >= floor:
            alloc[k] = max(alloc[k], min(floor, s))
    # Over cap: trim from the largest allocations (key order breaks ties).
    while sum(alloc.values()) > total:
        ranked = sorted(alloc.items(), key=lambda kv: (-kv[1], str(kv[0])))
        for k, a in ranked:
            if sum(alloc.values()) <= total:
                break
            if a > min(floor, sizes[k]):
                alloc[k] -= 1
    # Under cap: add one at a time, preferring the largest strata (key order
    # breaks ties), until the cap is met or no stratum has room left.
    while sum(alloc.values()) < total:
        progress = False
        ranked = sorted(alloc, key=lambda k: (-sizes[k], str(k)))
        for k in ranked:
            if alloc[k] < sizes[k]:
                alloc[k] += 1
                progress = True
                break
        if not progress:
            break
    return alloc


def build_package(batch_dir: Path, out_dir: Path, *,
                  total: int = 500, floor: int = DEFAULT_FLOOR) -> dict:
    manifest = json.loads((batch_dir / 'manifest.json').read_text(encoding='utf-8'))
    docs = [json.loads(line) for line in
            (batch_dir / 'documents.jsonl').read_text(encoding='utf-8').splitlines()
            if line.strip()]
    category_by_pk = {r['product_key']: r.get('category_code') or 'unknown'
                      for r in manifest.get('product_report', [])}

    specs = [d for d in docs if d['document_type'] == 'spec_sheet']
    tiers: dict[tuple, list[dict]] = {}
    for doc in specs:
        tiers.setdefault(_tier_key(doc, category_by_pk), []).append(doc)
    for key in tiers:
        tiers[key].sort(key=lambda d: d.get('product_key') or '')

    alloc = allocate(total, tiers, floor)
    sample: list[dict] = []
    tier_report = []
    for key in sorted(tiers):
        n = alloc[key]
        picked = [tiers[key][i] for i in _even_indices(len(tiers[key]), n)]
        sample.extend(picked)
        tier_report.append({'source_name': key[0], 'category_code': key[1],
                            'stratum_size': len(tiers[key]), 'sampled': n})
    sample.sort(key=lambda d: d.get('document_id') or '')

    out_dir.mkdir(parents=True, exist_ok=True)
    sample_path = out_dir / 'spec_sheet_stratified_sample.jsonl'
    sample_path.write_text(
        ''.join(json.dumps(d, ensure_ascii=False) + '\n' for d in sample),
        encoding='utf-8')

    warranties = [d for d in docs if d['document_type'] == 'warranty']
    candidate_path = out_dir / 'warranty_claim_dominant_candidates.jsonl'
    candidate_rows = []
    group_counts = Counter()
    for doc in warranties:
        cls = classify_warranty_document(doc)
        group_counts[cls.group] += 1
        if cls.group == 'claim_dominant':
            row = {k: doc[k] for k in (
                'document_id', 'product_key', 'title', 'source_url', 'source_name',
                'content_hash', 'fetched_at', 'retrieval_status') if k in doc}
            row['usable_claim_segments'] = cls.usable_claim_segments
            row['text'] = doc.get('text')
            candidate_rows.append(row)
    candidate_rows.sort(key=lambda r: r.get('document_id') or '')
    candidate_path.write_text(
        ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in candidate_rows),
        encoding='utf-8')

    sample_hash = hashlib.sha256(sample_path.read_bytes()).hexdigest()
    sample_manifest = {
        'schema_version': 1,
        'batch_id': manifest['batch_id'],
        'total_requested': total,
        'total_sampled': len(sample),
        'floor': floor,
        'spec_docs_total': len(specs),
        'stratification': {'key': '(source_name, category_code)',
                           'selection': 'evenly spaced by product_key within stratum'},
        'strata': tier_report,
        'sample_sha256': sample_hash,
        'warranty_docs_total': len(warranties),
        'warranty_group_counts': dict(group_counts),
        'warranty_candidates': len(candidate_rows),
        'note': ('All records keep retrieval_status=quarantined; license '
                 'approval pending. Sample is for AI review only.'),
    }
    sample_manifest_path = out_dir / 'sample_manifest.json'
    sample_manifest_path.write_text(
        json.dumps(sample_manifest, ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8')

    readme = out_dir / 'AI_REVIEW_SAMPLE_README.md'
    readme.write_text(_cover_note(sample_manifest), encoding='utf-8')
    return sample_manifest


def _cover_note(sm: dict) -> str:
    strata = sm['strata']
    lines = [
        '# AI review package — stratified spec_sheet sample + warranty candidates',
        '',
        f"Batch: `{sm['batch_id']}` (all records remain `retrieval_status=quarantined`; "
        'license approval pending).',
        '',
        '## Contents',
        '',
        '| File | Content |',
        '|---|---|',
        f"| `spec_sheet_stratified_sample.jsonl` | {sm['total_sampled']} spec_sheet records, "
        f"stratified by (source_name, category_code) out of {sm['spec_docs_total']} |",
        f"| `warranty_claim_dominant_candidates.jsonl` | {sm['warranty_candidates']} warranty "
        'records with clean claim evidence (classifier group `claim_dominant`) |',
        '| `sample_manifest.json` | exact allocation rules, per-stratum counts, sample hash |',
        '',
        '## Sampling rule (deterministic, reproducible)',
        '',
        f"- {sm['total_requested']} flat slots allocated proportionally across strata; "
        f"floor={sm['floor']} for strata with enough docs; even spacing by product_key "
        'within each stratum; ties break on key order.',
        '',
        '## Review asks',
        '',
        '1. Spec sample: model/variant consistency, unit/negation preservation, '
        'field boundary quality, cross-product contamination.',
        f"2. Warranty candidates: confirm the {sm['warranty_candidates']} claim_dominant "
        'records are genuine product warranty claims; the remaining '
        f"{sm['warranty_docs_total'] - sm['warranty_candidates']} warranty records are "
        'promotion/policy/noise and must stay out of retrieval.',
        '',
        '## Strata table',
        '',
        '| host | category | stratum size | sampled |',
        '|---|---|---:|---:|',
    ]
    for row in strata:
        lines.append(f"| {row['source_name']} | {row['category_code']} | "
                     f"{row['stratum_size']} | {row['sampled']} |")
    return '\n'.join(lines) + '\n'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch-dir',
                       default=r'data/rag_document_crawl/batch=rag-full-current-products-20261127')
    parser.add_argument('--out-dir', default=None,
                        help='default: <sibling of batch dir>/ai_review_package')
    parser.add_argument('--total', type=int, default=500)
    parser.add_argument('--floor', type=int, default=DEFAULT_FLOOR)
    args = parser.parse_args(argv)
    batch_dir = Path(args.batch_dir)
    out_dir = Path(args.out_dir) if args.out_dir else \
        batch_dir.parent / 'ai_review_package'
    sm = build_package(batch_dir, out_dir, total=args.total, floor=args.floor)
    print(f"sampled {sm['total_sampled']}/{sm['spec_docs_total']} spec sheets "
          f"across {len(sm['strata'])} strata")
    print(f"warranty candidates: {sm['warranty_candidates']} "
          f"of {sm['warranty_docs_total']} (groups={sm['warranty_group_counts']})")
    print(f"package written to: {out_dir}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
