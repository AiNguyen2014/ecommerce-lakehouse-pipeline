from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Iterable

from .mapper import SCHEMA_FIELDS


def write_batch(
    output_base: str | Path,
    ingest_date: str,
    batch_timestamp: str,
    marketplace: str,
    records: Iterable[dict[str, Any]],
) -> tuple[Path, Path]:
    """Write one marketplace batch as JSONL and CSV with identical columns."""
    batch_dir = Path(output_base) / f"ingest_date={ingest_date}" / f"batch={batch_timestamp}"
    batch_dir.mkdir(parents=True, exist_ok=True)
    records_list = [{field: record.get(field) for field in SCHEMA_FIELDS} for record in records]
    jsonl_path = batch_dir / f"{marketplace}.jsonl"
    csv_path = batch_dir / f"{marketplace}.csv"
    with jsonl_path.open("w", encoding="utf-8", newline="\n") as file_obj:
        for record in records_list:
            file_obj.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
    with csv_path.open("w", encoding="utf-8-sig", newline="") as file_obj:
        writer = csv.DictWriter(file_obj, fieldnames=SCHEMA_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records_list)
    return jsonl_path, csv_path


def write_success(output_base: str | Path, ingest_date: str, batch_timestamp: str) -> Path:
    marker = Path(output_base) / f"ingest_date={ingest_date}" / f"batch={batch_timestamp}" / "_SUCCESS"
    marker.touch()
    return marker
