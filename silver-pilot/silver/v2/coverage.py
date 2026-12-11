"""Profile finalized Bronze technical-field coverage against Silver v2 mappings."""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from pathlib import Path


def _walk(value, path=""):
    if isinstance(value, dict):
        for key, child in value.items():
            child_path = f"{path}/{key}".replace("//", "/")
            if isinstance(child, (dict, list)):
                yield from _walk(child, child_path)
            else:
                yield child_path, child
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from _walk(child, f"{path}/{index}")


def _read_jsonl(path: Path):
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                yield json.loads(line)


def profile(root: Path, config_path: Path) -> list[dict]:
    config = json.loads(config_path.read_text(encoding="utf-8"))
    mappings = config["mappings"]
    grouped = defaultdict(list)
    for mapping in mappings:
        grouped[(mapping["source"], mapping["source_category"], mapping["schema_version"])].append(mapping)

    rows = []
    for path in sorted(root.glob("**/products_*.json")):
        if path.name.startswith(("_inprogress_", "_work_")):
            continue
        records = list(_read_jsonl(path))
        if not records:
            continue
        sample = records[0]
        source = sample.get("source")
        category = sample.get("category")
        schema = str(sample.get("schema_version", 2))
        candidates = grouped.get((source, category, schema), [])
        mapping_stats = []
        for mapping in candidates:
            path_key = mapping["raw_specification_path"]
            values = []
            for record in records:
                value = record.get("specifications", {})
                parts = path_key.strip("/").split("/")
                if parts and parts[0] == "specifications":
                    parts = parts[1:]
                for part in parts:
                    value = value.get(part) if isinstance(value, dict) else None
                if value not in (None, ""):
                    values.append(str(value).strip())
            pattern = json.loads(mapping["review_guard"])["pattern"]
            matched = sum(bool(re.fullmatch(pattern, value, re.I)) for value in values)
            mapping_stats.append({"attribute": mapping["canonical_attribute_id"], "raw_key": mapping["raw_key"],
                                  "nonempty": len(values), "guard_matched": matched})
        prices = sum(record.get("price") not in (None, "", 0) for record in records)
        rows.append({"source": source, "category": category, "file": str(path), "records": len(records),
                     "priced": prices, "price_coverage": round(prices / len(records), 4),
                     "mapping_count": len(candidates), "mappings": mapping_stats})
    return rows


def main() -> int:
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    rows = profile(args.root, args.config)
    print(json.dumps(rows, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
