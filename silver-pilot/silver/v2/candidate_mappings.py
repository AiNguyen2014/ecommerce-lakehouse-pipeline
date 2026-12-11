"""Generate review-only Silver mapping candidates from finalized raw JSONL.

Candidates are evidence, not approvals. They are intentionally written outside
silver_v2.json and require human review plus descriptor pinning before use.
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from pathlib import Path

KEYS = {
    "monitors": {
        "Kích thước màn hình": "display.size",
        "Kích thước": "display.size",
        "Tần số quét": "display.refresh",
        "Refresh Rate": "display.refresh",
        "Thời gian đáp ứng": "display.response_time",
        "Response Time": "display.response_time",
        "Độ phân giải": "display.resolution",
        "Độ phân giải màn hình": "display.resolution",
        "Tấm nền": "display.panel",
        "Độ sáng": "display.brightness",
        "Cổng giao tiếp": "connectivity.interfaces",
    },
    "ram_modules": {
        "Dung lượng": "memory.module_capacity",
        "Dung lượng RAM": "memory.module_capacity",
        "Bus": "memory.speed",
        "Tốc độ Bus": "memory.speed",
        "Loại RAM": "memory.technology",
        "RAM type": "memory.technology",
        "Điện áp": "power.input_voltage",
    },
    "cameras": {
        "Độ phân giải ảnh": "camera.megapixels",
        "Độ phân giải": "camera.resolution",
        "Cảm biến": "camera.sensor",
        "Sensor": "camera.sensor",
        "Độ phân giải video": "camera.video_resolution",
        "Tốc độ khung hình": "camera.frame_rate",
        "Ống kính": "camera.lens",
        "Zoom": "camera.zoom",
    },
}


def _records(root: Path):
    for path in sorted(root.glob("**/products_*.json")):
        if path.name.startswith(("_inprogress_", "_work_")):
            continue
        with path.open(encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, 1):
                if line.strip():
                    yield path, line_number, json.loads(line)


def _subtype(category: str) -> str | None:
    return {"computer_monitors": "monitors", "monitor": "monitors", "ram": "ram_modules",
            "cameras": "cameras", "camera": "cameras"}.get(category)


def _shape(value):
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    return "string"


def generate(root: Path) -> list[dict]:
    grouped = defaultdict(list)
    for path, line_number, record in _records(root):
        subtype = _subtype(record.get("category", ""))
        if subtype is None:
            continue
        specs = record.get("specifications") or {}
        if not isinstance(specs, dict):
            continue
        for raw_key, attribute in KEYS[subtype].items():
            if raw_key not in specs or specs[raw_key] in (None, ""):
                continue
            value = str(specs[raw_key]).strip()
            grouped[(record.get("source"), record.get("category"),
                     str(record.get("schema_version", 2)), raw_key, attribute)].append(
                {"file": str(path), "line": line_number, "value": value,
                 "shape": _shape(specs[raw_key]), "product": record.get("product_name")})

    result = []
    for (source, category, schema, raw_key, attribute), evidence in sorted(grouped.items()):
        values = Counter(item["value"] for item in evidence)
        result.append({
            "source": source, "source_category": category, "schema_version": schema,
            "product_subtype": _subtype(category), "raw_specification_path": f"/specifications/{raw_key}",
            "raw_key": raw_key, "canonical_attribute_id": attribute,
            "observed_nonempty": len(evidence), "distinct_values": len(values),
            "observed_shapes": dict(Counter(item["shape"] for item in evidence)),
            "top_values": values.most_common(10), "representative_evidence": evidence[:5],
            "review_status": "CANDIDATE_REQUIRES_GUARD_AND_DESCRIPTOR_PIN",
        })
    return result


def main() -> int:
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(generate(args.root), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
