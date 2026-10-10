"""Write standardized hoanghamobile batches."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from .mapper import STANDARD_FIELDS


def _csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return value


def write_batch(products: list[dict[str, Any]], output_dir: Path | str) -> tuple[Path, Path, Path]:
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "products.json"
    csv_path = output_dir / "products.csv"
    success_path = output_dir / "_SUCCESS"
    success_path.unlink(missing_ok=True)
    with json_path.open("w", encoding="utf-8") as file:
        for product in products:
            file.write(json.dumps(product, ensure_ascii=False, separators=(",", ":")) + "\n")
    with csv_path.open("w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=STANDARD_FIELDS)
        writer.writeheader()
        for product in products:
            writer.writerow({field: _csv_value(product.get(field)) for field in STANDARD_FIELDS})
    success_path.touch()
    return json_path, csv_path, success_path
