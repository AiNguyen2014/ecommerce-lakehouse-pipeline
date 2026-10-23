"""Streaming JSON Lines only, with a category completion marker written last."""
import json
import os
import re
from pathlib import Path
from uuid import uuid4

SCHEMA_FIELDS = [
    'source', 'marketplace', 'category', 'item_id', 'brand', 'sku', 'product_name',
    'original_price', 'discount_percent', 'price', 'currency', 'condition',
    'stock_quantity', 'specifications', 'description', 'rating', 'review_count',
    'is_pre_order', 'buying_options', 'image_url', 'product_url', 'crawler_at',
]


class StreamingWriter:
    def __init__(self, output_dir, category, *, flush_every=200):
        if not re.fullmatch(r'[a-z0-9][a-z0-9_]*', category):
            raise ValueError('Invalid category filename')
        if flush_every < 1:
            raise ValueError('flush_every must be positive')
        self.root = Path(output_dir)
        self.category = category
        self.flush_every = flush_every
        self.count = 0
        self.finalized = False
        self.failed = False
        self.json_path = self.root / f'products_{category}.json'
        self.marker = self.root / f'_SUCCESS_{category}'
        self.temp_json = self.root / f'_inprogress_products_{category}.json'
        self.json_file = None

    def __enter__(self):
        if self.marker.exists() or (self.root / '_SUCCESS').exists():
            raise FileExistsError(f'Finalized/legacy batch is immutable: {self.root}; use a new batch ID')
        # Retry into fresh temp files, retaining the interrupted attempt for inspection.
        if self.temp_json.exists():
            attempt = uuid4().hex
            self.temp_json = self.root / f'_inprogress_products_{self.category}_{attempt}.json'
        self.root.mkdir(parents=True, exist_ok=True)
        try:
            self.json_file = self.temp_json.open('x', encoding='utf-8', newline='')
        except BaseException:
            self.close()
            raise
        return self

    def append(self, record):
        if self.finalized or self.failed:
            raise RuntimeError('Writer cannot accept records after failure/finalization')
        if set(record) != set(SCHEMA_FIELDS):
            self.failed = True
            raise ValueError('Record must contain exactly the 22 schema fields')
        ordered = {field: record[field] for field in SCHEMA_FIELDS}
        try:
            serialized = json.dumps(ordered, ensure_ascii=False, allow_nan=False)
            self.json_file.write(serialized + '\n')
            self.count += 1
            if self.count % self.flush_every == 0:
                self.flush()
        except BaseException:
            self.failed = True
            raise

    def flush(self):
        for handle in (self.json_file,):
            if handle is not None and not handle.closed:
                handle.flush()
                os.fsync(handle.fileno())

    def close(self):
        for handle in (self.json_file,):
            if handle is not None and not handle.closed:
                handle.close()

    def finalize(self):
        if self.failed or self.finalized:
            raise RuntimeError('Cannot finalize failed/already finalized output')
        self.flush()
        self.close()
        renamed_json = marker_created = False
        try:
            os.replace(self.temp_json, self.json_path)
            renamed_json = True
            with self.marker.open('xb') as handle:
                marker_created = True
                handle.flush()
                os.fsync(handle.fileno())
        except BaseException:
            if marker_created:
                self.marker.unlink()
            if renamed_json:
                os.replace(self.json_path, self.temp_json)
            raise
        self.finalized = True

    def __exit__(self, *exc):
        try:
            self.flush()
        finally:
            self.close()
