"""Read-only analysis of the frozen 22 October inventory; not a Silver job.

Run from the repository root with python -B. Writes only beside this script.
Input eligibility comes from the historical inventory, then bytes are rehashed.
No discovery of live files, crawler imports, Spark or network operations.
"""
import ast
import collections
import csv
import datetime
import decimal
import hashlib
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = pathlib.Path(__file__).resolve().parent
INVENTORY = ROOT / "eda/reports/data_inventory_20261022/final/files_inventory.csv"
REGISTRY = ROOT / "eda/reports/chatgpt_handoff_2026-10-20/evidence/final/07_candidate_category_mappings.csv"


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def write_csv(name, data):
    with (OUT / name).open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(data[0]))
        writer.writeheader()
        writer.writerows(data)


def new_source():
    return {"rows": 0, "null": collections.Counter(),
            "types": collections.defaultdict(collections.Counter),
            "keys": collections.Counter(), "buying": collections.Counter(),
            "categories": collections.Counter(), "quality": collections.Counter()}


def main():
    tree = ast.parse((ROOT / "crawlers/common/writer.py").read_text(encoding="utf-8"))
    fields = next(ast.literal_eval(node.value) for node in tree.body
                  if isinstance(node, ast.Assign)
                  and any(isinstance(t, ast.Name) and t.id == "SCHEMA_FIELDS" for t in node.targets))
    if len(fields) != 22 or len(set(fields)) != 22:
        raise ValueError("Unexpected source schema contract")
    files = [r for r in rows(INVENTORY) if r["validation_status"] == "validated_local"]
    agg = collections.defaultdict(new_source)
    grouped = collections.defaultdict(collections.Counter)
    checks, buying_examples = [], {}
    exact_duplicates = 0
    for descriptor in files:
        path = (ROOT / descriptor["path"]).resolve()
        if not path.is_relative_to(ROOT / "data/processed"):
            raise ValueError("Input outside processed root")
        hasher, count, seen = hashlib.sha256(), 0, set()
        with path.open("rb") as stream:
            for line in stream:
                hasher.update(line)
                if not line.strip():
                    continue
                record = json.loads(line, parse_float=decimal.Decimal)
                if not isinstance(record, dict) or set(record) != set(fields):
                    raise ValueError("Schema mismatch: " + descriptor["path"])
                if record["source"] != descriptor["source"] or record["category"] != descriptor["category"]:
                    raise ValueError("Input identity mismatch: " + descriptor["path"])
                count += 1
                source = record["source"]
                a = agg[source]
                a["rows"] += 1
                a["categories"][record["category"]] += 1
                group = grouped[(source, record["marketplace"], record["category"],
                                 descriptor["ingest_date"], descriptor["batch_id"])]
                group["rows"] += 1
                canonical = json.dumps(record, sort_keys=True, ensure_ascii=False, default=str)
                if canonical in seen:
                    exact_duplicates += 1
                seen.add(canonical)
                for field, value in record.items():
                    kind = ("null" if value is None else "boolean" if isinstance(value, bool)
                            else "object" if isinstance(value, dict) else "array" if isinstance(value, list)
                            else "number" if isinstance(value, (int, decimal.Decimal)) else "string")
                    a["types"][field][kind] += 1
                    if value is None:
                        a["null"][field] += 1
                        group[field + ":null"] += 1
                    elif isinstance(value, str) and not value.strip():
                        group[field + ":empty_string"] += 1
                    elif isinstance(value, (dict, list)) and not value:
                        group[field + ":empty_container"] += 1
                    elif isinstance(value, decimal.Decimal) and not value.is_finite():
                        group[field + ":nonfinite"] += 1
                specs = record.get("specifications")
                if isinstance(specs, dict):
                    a["keys"].update(specs.keys())
                for option in record.get("buying_options") or []:
                    a["buying"][type(option).__name__] += 1
                    buying_examples.setdefault(source, option)
                for field in ("price", "original_price", "rating", "stock_quantity", "review_count"):
                    value = record.get(field)
                    if isinstance(value, (int, decimal.Decimal)) and not isinstance(value, bool):
                        if value == 0:
                            a["quality"][field + "_zero"] += 1
                        if value < 0:
                            a["quality"][field + "_negative"] += 1
                rating = record.get("rating")
                if rating is not None and rating > 5:
                    a["quality"]["rating_above_5_scale_unverified"] += 1
                price, original = record.get("price"), record.get("original_price")
                if price is not None and original is not None and price > original:
                    a["quality"]["price_above_original"] += 1
        if hasher.hexdigest() != descriptor["sha256"]:
            raise ValueError("Historical input changed: " + descriptor["path"])
        if count != int(descriptor["product_records"]):
            raise ValueError("Historical count changed: " + descriptor["path"])
        checks.append({"path": descriptor["path"], "sha256": hasher.hexdigest(), "rows": count})
    result = {
        "scope": "126 validated_local files frozen in 2026-10-22 final inventory; full rows, no remote verification",
        "generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "files": len(files), "rows": sum(a["rows"] for a in agg.values()),
        "schema_fields": fields, "schema_mismatches": 0,
        "hash_mismatches": [], "exact_duplicates_within_file": exact_duplicates,
        "exact_duplicate_definition": "sorted-key JSON equality including crawler_at; Decimal values rendered as strings; diagnostic only, not a dedup rule",
        "sources": {s: {"rows": a["rows"], "null_counts": dict(a["null"]),
                        "runtime_types": {k: dict(v) for k, v in a["types"].items()},
                        "categories": dict(a["categories"]),
                        "top_specification_keys": a["keys"].most_common(20),
                        "buying_option_element_types": dict(a["buying"]),
                        "quality_counts": dict(a["quality"])} for s, a in agg.items()},
        "buying_examples": buying_examples, "input_checks": checks,
    }
    (OUT / "analysis_evidence.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    missing = []
    for (source, marketplace, category, date, batch), counts in sorted(grouped.items()):
        for field in fields:
            missing.append({"source": source, "marketplace": marketplace, "source_category": category,
                            "ingest_date": date, "batch_id": batch, "field": field,
                            "rows": counts["rows"], "null": counts[field + ":null"],
                            "empty_string": counts[field + ":empty_string"],
                            "empty_container": counts[field + ":empty_container"],
                            "nonfinite_decimal": counts[field + ":nonfinite"]})
    write_csv("missingness_by_unit_batch_field.csv", missing)
    direct = {"laptop": ("computers", "laptops"), "computer_monitors": ("displays", "monitors"),
              "monitor": ("displays", "monitors"), "tablet": ("mobile_tablets", "tablets"),
              "printers": ("office_equipment", "printers"), "software": ("other_electronics", "software"),
              "recording_microphone": ("audio_video", "microphones"),
              "computer_cases": ("computer_components", "cases"),
              "cpu_coolers": ("computer_components", "cooling"), "cpus": ("computer_components", "cpus"),
              "motherboards": ("computer_components", "motherboards"),
              "power_supplies": ("computer_components", "psus"), "ram": ("computer_components", "ram")}
    mapping = []
    for r in rows(REGISTRY):
        source, category = r["source"], r["source_category"]
        count = agg[source]["categories"][category] if source in agg else 0
        main_cat, sub = direct.get(category, ("", ""))
        mapping.append({"source": source, "marketplace": r["marketplace"], "source_category": category,
                        "observed_rows": count, "candidate_main_category": main_cat,
                        "candidate_subcategory": sub,
                        "status": "no_validated_input" if not count else "direct_candidate_requires_review" if sub else "product_level_review",
                        "approved": "false", "listing_url_evidence": r["listing_url"],
                        "notes": "Historical registry; no mapping applied. Zero rows does not mean empty catalog."})
    write_csv("category_mapping_review.csv", mapping)
    print(json.dumps({"files": len(files), "rows": result["rows"], "mapping_rows": len(mapping),
                      "missingness_rows": len(missing), "exact_duplicates_within_file": exact_duplicates,
                      "quality": {s: dict(a["quality"]) for s, a in agg.items()}}))


if __name__ == "__main__":
    main()
