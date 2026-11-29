"""Build a deterministic product-only input snapshot from Gold frames."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable
from urllib.parse import urlparse


def load_frames(path: str | Path) -> dict:
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _valid_http_url(value: object) -> bool:
    if not isinstance(value, str):
        return False
    parsed = urlparse(value.strip())
    return parsed.scheme in {'http', 'https'} and bool(parsed.netloc)


def select_products(frames: dict, *, laptop_limit: int = 10,
                    desktop_limit: int = 5, all_current: bool = False) -> list[dict]:
    """Select current products, stable by product_key; never select offers.

    The default remains the small review sample. ``all_current`` is used only
    by the explicit one-shot full crawl and selects every current Gold product.
    """
    if laptop_limit < 0 or desktop_limit < 0:
        raise ValueError('sample limits must be non-negative')
    rows = [row for row in frames.get('dim_product', [])
            if row.get('is_current') is True]
    if all_current:
        selection = sorted(rows, key=lambda row: str(row.get('product_key', '')))
    else:
        selection = []
        for category, limit in (('laptop', laptop_limit),
                                ('desktop_computers', desktop_limit)):
            pool = sorted((row for row in rows if row.get('category_code') == category),
                          key=lambda row: str(row.get('product_key', '')))
            selection.extend(pool[:limit])
    selected = []
    for row in selection:
            selected.append({
                'product_key': row.get('product_key'),
                'brand': row.get('brand'),
                'product_name': row.get('product_name'),
                'category_code': row.get('category_code'),
                'product_url': row.get('product_url'),
                'is_active': row.get('is_active'),
                'gold_snapshot_id': frames.get('gold_snapshot_id'),
                'source_snapshot_id': frames.get('source_snapshot_id'),
                'input_status': 'ready' if _valid_http_url(row.get('product_url'))
                                else 'invalid_product_url',
            })
    return selected


def write_jsonl(rows: Iterable[dict], path: str | Path) -> int:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open('w', encoding='utf-8', newline='') as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + '\n')
            count += 1
    return count
