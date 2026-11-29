"""Review CSV projection for document crawl results."""
from __future__ import annotations

import csv
from pathlib import Path

CSV_FIELDS = [
    'document_id', 'product_key', 'category_code', 'brand', 'product_name',
    'document_type', 'title', 'source_url', 'source_name', 'language',
    'mapping_tier', 'mapping_status', 'crawl_status', 'retrieval_status',
    'fetched_at', 'content_hash', 'text_length', 'text_preview', 'error_reason',
]


def write_review_csv(rows: list[dict], path: str | Path, preview_chars: int = 1200) -> int:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction='ignore')
        writer.writeheader()
        for row in rows:
            out = {field: row.get(field) for field in CSV_FIELDS}
            text = row.get('text') or ''
            out['text_length'] = len(text)
            out['text_preview'] = text[:preview_chars]
            writer.writerow(out)
    return len(rows)
