"""Bounded local Silver preparation; default is a read-only dry run.

Only explicitly selected files are read. Python handles bounded validation and
candidate history; Spark materializes the explicit 22-field contract. No source
specific rating scale, variant resolution, or production publication is implied.
D1.1/D1.2/D6.1 are approved. Source identity verification remains evidence-gated.
Five logical tables share one atomic local publication store; no table is created
or migrated automatically. This coordination protocol is local-pilot only.
"""
import argparse
import base64
from collections import Counter, defaultdict
from contextlib import contextmanager
import csv
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit
from pyspark.sql import SparkSession, types as T

FIELDS = [
    "source", "marketplace", "category", "item_id", "brand", "sku",
    "product_name", "original_price", "discount_percent", "price",
    "currency", "condition", "stock_quantity", "specifications",
    "description", "rating", "review_count", "is_pre_order",
    "buying_options", "image_url", "product_url", "crawler_at",
]

VERSION = "silver-pilot-v3-d1-d6-1"
STORE = "silver_local.silver_test.silver_publication_store_v3"
LOCAL_LOCK = "/lakehouse/warehouse/.silver-pilot-publisher.lock"
# Repetition in three crawls does not prove supplier ID stability/uniqueness.
# Future entries require reviewed evidence, source+marketplace scope, and ordered
# verified methods, e.g. {("source", "marketplace"): {"methods": ("item_id",),
# "evidence": "reviewed evidence reference"}}. There is no CLI trust override.
VERIFIED_IDENTITY_POLICIES = {}
MAX_STORE_ROWS = 15000
TAXONOMY_ROOT = "Electronic Products"
TAXONOMY = {
    "Computers": ("laptops", "desktop_pcs"),
    "Computer Components": (), "Displays": ("monitors",),
    "Office Equipment": (), "Peripherals & Accessories": (),
    "Network & Storage": (), "Mobile & Tablets": ("tablets",),
    "Audio & Video": (), "Other Electronics": (),
}
# Only source/unit scopes inspected in this task may promote a category.
CATEGORY_MAP_V1 = {("hoanghamobile", "laptop"): "laptops"}
CATEGORY_CANDIDATES = {
    "laptop": "laptops", "computer_monitors": "monitors",
    "desktop_computers": "desktop_pcs",
}
# Aliases observed in the three local HH batches. Compound/variant-bearing
# values remain raw; alias recognition alone is not evidence of installed capacity.
SPEC_ALIASES = {
    "CPU": "cpu_model", "Bộ vi xử lý": "cpu_model",
    "Bộ vi xử lý (CPU)": "cpu_model", "Số hiệu CPU": "cpu_model",
    "RAM": "ram", "Bộ nhớ RAM": "ram", "RAM lắp sẵn": "ram",
    "Ổ cứng": "storage", "Ổ cứng mặc định": "storage", "SSD": "storage",
    "Khối lượng": "weight", "Trọng lượng": "weight",
    "Hệ điều hành": "operating_system", "Chuẩn RAM": "ram_technology",
    "Tần số quét": "refresh", "Tần số quét màn hình": "refresh",
    "Độ phân giải": "resolution", "Tấm nền": "panel",
    "Số nhân": "cores", "Số luồng": "threads",
    "Card đồ họa": "gpu_model", "Card đồ hoạ": "gpu_model",
    "Đồ họa tích hợp": "integrated_gpu", "Card on-board": "integrated_gpu",
}
MAX_TOTAL_LINES = 1500
MAX_TOTAL_BYTES = 16 * 1024 * 1024
MAX_LINE_BYTES = 256 * 1024
MAX_INPUT_FILES = 16
IMPORTANT_FIELDS = ("item_id", "sku", "category", "price", "original_price",
                    "currency", "rating", "stock_quantity", "crawler_at")

value_type = T.StructType([
    T.StructField("text_value", T.StringType()),
    T.StructField("number_value", T.DecimalType(24, 6)),
    T.StructField("boolean_value", T.BooleanType()),
    T.StructField("unit", T.StringType()),
    T.StructField("raw_paths", T.ArrayType(T.StringType(), containsNull=False)),
])
spec_type = T.StructType([
    T.StructField("attributes", T.MapType(T.StringType(), T.ArrayType(value_type, False), False)),
    T.StructField("unmapped", T.MapType(T.StringType(), T.StringType(), False)),
])

SCHEMA = T.StructType([
    T.StructField("source", T.StringType(), False),
    T.StructField("marketplace", T.StringType(), False),
    T.StructField("category", T.StringType()),
    T.StructField("item_id", T.StringType()),
    T.StructField("brand", T.StringType()),
    T.StructField("sku", T.StringType()),
    T.StructField("product_name", T.StringType(), False),
    T.StructField("original_price", T.DecimalType(20, 4)),
    T.StructField("discount_percent", T.DecimalType(9, 4)),
    T.StructField("price", T.DecimalType(20, 4)),
    T.StructField("currency", T.StringType()),
    T.StructField("condition", T.StringType()),
    T.StructField("stock_quantity", T.LongType()),
    T.StructField("specifications", spec_type),
    T.StructField("description", T.StringType()),
    T.StructField("rating", T.DecimalType(12, 4)),
    T.StructField("review_count", T.LongType()),
    T.StructField("is_pre_order", T.BooleanType()),
    T.StructField("buying_options", T.ArrayType(T.StringType(), False)),
    T.StructField("image_url", T.StringType()),
    T.StructField("product_url", T.StringType()),
    T.StructField("crawler_at", T.TimestampType()),
])


def stable_json(value):
    """Stable encoding retaining Decimal tokens separately from native strings."""
    def encode(obj):
        if isinstance(obj, Decimal):
            return {"decimal_token": str(obj)}
        if isinstance(obj, datetime):
            return obj.isoformat(timespec="microseconds")
        raise TypeError(type(obj).__name__)
    return json.dumps(value, default=encode, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


def digest(value):
    # Tag every node so a native object cannot impersonate a Decimal token.
    def typed(obj):
        if isinstance(obj, dict):
            return ["object", [[k, typed(v)] for k, v in sorted(obj.items())]]
        if isinstance(obj, (list, tuple)):
            return ["array", [typed(v) for v in obj]]
        if isinstance(obj, Decimal):
            # Equal JSON numbers are equal information, despite lexical scale.
            sign, digits, exponent = obj.as_tuple()
            digits = list(digits)
            while len(digits) > 1 and digits[-1] == 0:
                digits.pop()
                exponent += 1
            return ["number", [sign, digits, exponent] if obj else [0, [0], 0]]
        if type(obj) is int:
            return typed(Decimal(obj))
        if isinstance(obj, datetime):
            return ["timestamp", obj.isoformat(timespec="microseconds")]
        return [type(obj).__name__, obj]
    return hashlib.sha256(stable_json(typed(value)).encode("utf-8")).hexdigest()


def strict_json(text):
    def pairs(items):
        obj = {}
        for key, value in items:
            if key in obj:
                raise ValueError("json:duplicate_key")
            obj[key] = value
        return obj

    def nonfinite(token):
        raise ValueError("json:nonfinite")
    parsed = json.loads(text, parse_float=Decimal, object_pairs_hook=pairs,
                        parse_constant=nonfinite)

    def unicode_check(value):
        if isinstance(value, str):
            value.encode("utf-8")  # Reject escaped unpaired surrogates, too.
        elif isinstance(value, dict):
            for key, item in value.items():
                unicode_check(key)
                unicode_check(item)
        elif isinstance(value, list):
            for item in value:
                unicode_check(item)
    unicode_check(parsed)
    return parsed


def compatible_spec_envelope(specs):
    """Validate previously structured values before preserving their envelope."""
    if set(specs) != {"attributes", "unmapped"}:
        return False
    if not isinstance(specs["attributes"], dict) or not isinstance(specs["unmapped"], dict):
        return False
    if not all(isinstance(v, str) for v in specs["unmapped"].values()):
        return False
    expected = {"text_value", "number_value", "boolean_value", "unit", "raw_paths"}
    for values in specs["attributes"].values():
        if not isinstance(values, list):
            return False
        for value in values:
            if not isinstance(value, dict) or set(value) != expected:
                return False
            if any(value[k] is not None and not isinstance(value[k], str) for k in ("text_value", "unit")):
                return False
            if value["boolean_value"] is not None and type(value["boolean_value"]) is not bool:
                return False
            number = value["number_value"]
            if number is not None:
                if type(number) not in (int, Decimal):
                    return False
                number = Decimal(number)
                if not number.is_finite() or abs(number) >= Decimal("1e18"):
                    return False
                try:
                    if number != number.quantize(Decimal("0.000001")):
                        return False
                except InvalidOperation:
                    return False
            if not isinstance(value["raw_paths"], list) or not value["raw_paths"] or not all(
                    isinstance(p, str) and p.startswith("/") for p in value["raw_paths"]):
                return False
    return True


def normalize_specs(specs, source, category, issues):
    """Extract conservative candidates; keep even mapped source values as raw.

    Lists support multiple readings. Compound strings are never split into
    installed configurations. Coverage counts recognized paths, not deleted raw.
    """
    if specs is None:
        return None, 0, 0
    if not isinstance(specs, dict):
        issues.append("specifications:unexpected_shape")
        return {"attributes": {}, "unmapped": {"/": stable_json(specs)}}, 0, 1
    if compatible_spec_envelope(specs):
        envelope = {"attributes": {}, "unmapped": dict(specs["unmapped"])}
        for name, values in specs["attributes"].items():
            envelope["attributes"][name] = [dict(v, number_value=Decimal(v["number_value"])
                                                   if v["number_value"] is not None else None) for v in values]
        issues.append("specifications:prestructured_mapping_unverified")
        # Preserving a supplied mapping is not newly verified source coverage.
        return envelope, 0, len(specs["unmapped"]) + len(specs["attributes"])
    attributes, unmapped, mapped = {}, {}, 0
    for key, raw in sorted(specs.items()):
        path = "/" + key.replace("~", "~0").replace("/", "~1")
        unmapped[path] = stable_json(raw)
        alias = SPEC_ALIASES.get(key) if (source, category) == ("hoanghamobile", "laptop") else None
        readings = raw if isinstance(raw, list) else [raw]
        recognized = False
        for reading in readings:
            if not isinstance(reading, str) or not reading.strip():
                continue
            text = reading.strip()
            values = []

            def add(name, value, unit=None):
                values.append((name, {"text_value": value if isinstance(value, str) else None,
                                      "number_value": value if isinstance(value, Decimal) else None,
                                      "boolean_value": None, "unit": unit, "raw_paths": [path]}))

            # Full matches exclude maxima, upgrade options and alternate variants.
            if alias == "ram":
                match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*GB(?:\s+((?:LP)?DDR[345](?:X)?))?(?:\s+SO-DIMM)?", text, re.I)
                if match:
                    add("ram_capacity_gb", Decimal(match[1]), "GB")
                    if match[2]:
                        add("ram_technology", match[2].upper())
            elif alias == "storage":
                match = re.fullmatch(r"(?:SSD\s+)?(\d+(?:\.\d+)?)\s*GB(?:\s+SSD)?", text, re.I)
                if match:
                    add("storage_capacity_gb", Decimal(match[1]), "GB")
                    if "SSD" in text.upper() or key == "SSD":
                        add("storage_type", "SSD")
            elif alias in ("weight", "refresh", "cores", "threads"):
                pattern, name, unit = {
                    "weight": (r"(\d+(?:\.\d+)?)\s*kg", "weight_kg", "kg"),
                    "refresh": (r"(\d+(?:\.\d+)?)\s*Hz", "display_refresh_hz", "Hz"),
                    "cores": (r"(\d+)\s*(?:nhân|cores?)", "cpu_core_count", "count"),
                    "threads": (r"(\d+)\s*(?:luồng|threads?)", "cpu_thread_count", "count"),
                }[alias]
                match = re.fullmatch(pattern, text, re.I)
                if match:
                    add(name, Decimal(match[1]), unit)
            elif alias == "resolution":
                match = re.fullmatch(r"(\d{3,5})\s*[x×]\s*(\d{3,5})(?:\s*pixels?)?", text, re.I)
                if match:
                    add("display_resolution", match[1] + "x" + match[2])
            elif alias == "panel" and text.upper() in ("IPS", "OLED", "TN", "VA"):
                add("display_panel", text.upper())
            elif alias == "ram_technology" and re.fullmatch(r"(?:LP)?DDR[345]X?", text, re.I):
                add("ram_technology", text.upper())
            elif alias == "operating_system" and re.fullmatch(r"Windows (?:10|11)(?: Home| Pro)?|macOS|Linux|FreeDOS", text, re.I):
                add("operating_system", text)
            elif alias == "cpu_model" and re.fullmatch(
                    r"Intel Core (?:Ultra )?(?:i[3579]-\d{4,5}[A-Z]{0,3}|[3579] \d{3}[A-Z]{0,3})"
                    r"|AMD Ryzen (?:AI )?[3579] \d{2,4}[A-Z]{0,3}", text):
                add("cpu_model", text)
                add("cpu_manufacturer", text.split()[0])
            elif alias in ("gpu_model", "integrated_gpu") and re.fullmatch(
                    r"Intel (?:Graphics|UHD Graphics(?: \d{3})?|Iris Xe Graphics|Arc \d{3}[A-Z]?)"
                    r"|AMD Radeon (?:Graphics|\d{3,4}[A-Z]{0,2})"
                    r"|NVIDIA GeForce (?:RTX|GTX) \d{4}(?: Ti)?", text):
                add("gpu_model", text)
                add("gpu_manufacturer", text.split()[0])
                if alias == "integrated_gpu":
                    add("gpu_classification", "integrated")
            for name, value in values:
                number = value["number_value"]
                if number is not None and (number <= 0 or number >= Decimal("1e18") or number.as_tuple().exponent < -6):
                    continue
                bucket = attributes.setdefault(name, [])
                existing = next((v for v in bucket if all(v[k] == value[k] for k in ("text_value", "number_value", "unit"))), None)
                if existing is not None:
                    existing["raw_paths"] = sorted(set(existing["raw_paths"] + [path]))
                else:
                    bucket.append(value)
                recognized = True
        mapped += int(recognized)
    if mapped < len(specs):
        issues.append("specifications:unmapped_pending_review")
    if any(len(values) > 1 for values in attributes.values()):
        issues.append("specifications:multiple_values_review")
    return {"attributes": attributes, "unmapped": unmapped}, mapped, len(specs)


def normalize(raw):
    """Return the 22-field product, warnings and coverage, or quarantine.

    Raw evidence retains invalid native values. Numeric strings have no approved
    coercion rule. Rating scale and stock availability are deliberately unknown.
    """
    if not isinstance(raw, dict) or set(raw) != set(FIELDS):
        raise ValueError("schema:22_field_mismatch")
    issues = []
    product = dict.fromkeys(FIELDS)
    text_fields = set(FIELDS) - {"original_price", "discount_percent", "price", "rating",
                                "stock_quantity", "review_count", "specifications",
                                "crawler_at", "buying_options", "is_pre_order"}
    for key in sorted(text_fields):
        value = raw[key]
        if value is None:
            continue
        if key == "item_id" and type(value) is int:
            product[key] = str(value)  # Original native type remains in raw evidence.
        elif not isinstance(value, str):
            raise ValueError(key + ":invalid_type")
        else:
            product[key] = value if value.strip() else None
            if product[key] is None:
                issues.append(key + ":empty_string")
    if any(product[k] is None for k in ("source", "marketplace", "product_name")):
        raise ValueError("core_fields:missing")

    def number(key, precision, scale, upper=None):
        value = raw[key]
        if value is None:
            return None
        if type(value) not in (int, Decimal):
            raise ValueError(key + ":invalid_numeric_type")
        value = Decimal(value)
        if not value.is_finite() or value < 0 or value >= Decimal(10) ** (precision - scale):
            raise ValueError(key + ":out_of_range")
        try:
            quantized = value.quantize(Decimal(1).scaleb(-scale))
        except InvalidOperation as exc:
            raise ValueError(key + ":unsupported_precision") from exc
        if value != quantized:
            raise ValueError(key + ":unsupported_scale")
        if upper is not None and value > upper:
            raise ValueError(key + ":out_of_range")
        return quantized

    for key in ("price", "original_price"):
        product[key] = number(key, 20, 4)
    product["discount_percent"] = number("discount_percent", 9, 4, 100)
    product["rating"] = number("rating", 12, 4)
    for key in ("stock_quantity", "review_count"):
        value = raw[key]
        if value is not None and (type(value) is not int or not 0 <= value <= 9223372036854775807):
            raise ValueError(key + ":invalid_integer")
        product[key] = value
    for key in ("is_pre_order", "buying_options"):
        value = raw[key]
        valid = (value is None or type(value) is bool) if key == "is_pre_order" else (
            value is None or (isinstance(value, list) and all(isinstance(v, str) and v.strip() for v in value)))
        if not valid:
            raise ValueError(key + ":invalid_type")
        product[key] = value
    stamp = raw["crawler_at"]
    try:
        if not isinstance(stamp, str) or "T" not in stamp:
            raise ValueError
        stamp = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp.utcoffset() is None:
            raise ValueError
        product["crawler_at"] = stamp.astimezone(timezone.utc).replace(tzinfo=None)
    except (ValueError, OverflowError):
        issues.append("crawler_at:invalid_or_naive")
    source, category = product["source"], raw["category"]
    product["category"] = CATEGORY_MAP_V1.get((source, category))
    if product["category"] is None:
        issues.append("category:requires_mapping_review")
    specs, mapped, total = normalize_specs(raw["specifications"], source, category, issues)
    product["specifications"] = specs
    if product["price"] is None:
        issues.append("price:explicit_null")
    elif product["price"] == 0:
        issues.append("price:zero_semantics_unknown")
    if product["currency"] is None:
        issues.append("currency:missing")
    if product["rating"] is not None:
        issues.append("rating:scale_unverified")
    if product["stock_quantity"] is not None:
        issues.append("stock_quantity:availability_semantics_unverified")
    if product["price"] is not None and product["original_price"] is not None and product["price"] > product["original_price"]:
        issues.append("price:above_original")
    if not any(product[k] is not None for k in ("item_id", "sku", "product_url")):
        issues.append("identity:insufficient_evidence")
    if product["product_url"] is not None:
        try:
            url = urlsplit(product["product_url"])
            valid = url.scheme in ("http", "https") and bool(url.hostname) and not url.username and not url.password
        except ValueError:
            valid = False
        if not valid:
            issues.append("product_url:invalid")
    return product, sorted(set(issues)), (mapped, total)


def select_inputs(args):
    """Explicit paths only. Metadata is an assertion, not a production manifest.

    Copied files use SOURCE/CATEGORY_YYYY-MM-DD.jsonl; original partition paths
    use SOURCE/ingest_date=DATE/batch=ID/products_CATEGORY.json. Otherwise supply
    --input-metadata as an inline JSON array aligned with the flattened paths:
    logical_path, source, category, ingest_date, batch_id, sha256 (all strings).
    """
    paths = [p for group in args.input for p in group]
    if not 1 <= len(paths) <= MAX_INPUT_FILES:
        raise ValueError("input:file_count_limit")
    metadata = strict_json(args.input_metadata) if args.input_metadata else [None] * len(paths)
    if not isinstance(metadata, list) or len(metadata) != len(paths):
        raise ValueError("input:metadata_count_mismatch")
    descriptors, resolved, logical_paths = [], set(), set()
    total_bytes = 0
    for value, explicit in zip(paths, metadata):
        path = Path(value)
        if any(c in value for c in ("*", "?", "://")) or ".." in path.parts:
            raise ValueError("input:ambiguous_or_remote_path")
        if value.startswith(("\\\\", "//")):
            raise ValueError("input:nonlocal_path")
        if any(p.is_symlink() or (hasattr(p, "is_junction") and p.is_junction()) for p in (path, *path.parents)):
            raise ValueError("input:linked_path")
        canonical = path.resolve(strict=True)
        if not canonical.is_file() or canonical in resolved:
            raise ValueError("input:not_unique_regular_file")
        resolved.add(canonical)
        if canonical.suffix not in (".jsonl", ".json"):
            raise ValueError("input:jsonl_extension_required")
        size = canonical.stat().st_size
        total_bytes += size
        if total_bytes > args.max_bytes:
            raise ValueError("input:total_byte_cap")
        hasher = hashlib.sha256()
        with canonical.open("rb") as stream:
            remaining = args.max_bytes + 1
            while remaining:
                chunk = stream.read(min(65536, remaining))
                if not chunk:
                    break
                hasher.update(chunk)
                remaining -= len(chunk)
            if remaining == 0:
                raise ValueError("input:changed_or_oversized_file")
        sha = hasher.hexdigest()
        copied = re.fullmatch(r"(?P<category>[a-z_]+)_(?P<date>\d{4}-\d{2}-\d{2})\.jsonl", path.name)
        partition = re.fullmatch(r"products_(?P<category>[a-z_]+)\.json", path.name)
        if explicit is not None:
            required = {"logical_path", "source", "category", "ingest_date", "batch_id", "sha256"}
            if not isinstance(explicit, dict) or set(explicit) != required or not all(isinstance(v, str) and v for v in explicit.values()):
                raise ValueError("input:invalid_metadata_descriptor")
            info = dict(explicit)
            if info["sha256"] != sha:
                raise ValueError("input:sha256_mismatch")
        elif copied:
            source = path.parent.name
            info = {"source": source, "category": copied["category"], "ingest_date": copied["date"],
                    "batch_id": "local-copy-" + copied["date"],
                    "logical_path": "pilot_input/" + source + "/" + path.name}
        elif partition and path.parent.name.startswith("batch=") and path.parent.parent.name.startswith("ingest_date="):
            source = path.parent.parent.parent.name
            info = {"source": source, "category": partition["category"],
                    "ingest_date": path.parent.parent.name[12:], "batch_id": path.parent.name[6:],
                    "logical_path": "/".join(path.parts[-5:])}
        else:
            raise ValueError("input:explicit_metadata_required")
        logical = info["logical_path"]
        if (not re.fullmatch(r"[A-Za-z0-9_./=+-]+", logical) or logical.startswith("/")
                or any(p in ("", ".", "..") for p in logical.split("/")) or logical in logical_paths):
            raise ValueError("input:invalid_or_duplicate_logical_path")
        logical_paths.add(logical)
        date.fromisoformat(info["ingest_date"])
        if (info["source"], info["category"]) != ("hoanghamobile", "laptop"):
            raise ValueError("input:unsupported_source_adapter")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", info["batch_id"]):
            raise ValueError("input:invalid_batch_id")
        info.update(path=canonical, sha256=sha, bytes=size)
        descriptors.append(info)
    batches = [(d["source"], d["category"], d["ingest_date"], d["batch_id"]) for d in descriptors]
    if len(batches) != len(set(batches)):
        raise ValueError("input:ambiguous_batch_descriptors")
    dates = Counter((d["source"], d["category"], d["ingest_date"]) for d in descriptors)
    for d in descriptors:
        if dates[(d["source"], d["category"], d["ingest_date"])] > 1:
            # Source batch names are not generally a chronological sequence.
            try:
                batch_time = datetime.strptime(d["batch_id"], "%Y%m%dT%H%M%SZ")
            except ValueError as exc:
                raise ValueError("input:ambiguous_same_date_batch_order") from exc
            if batch_time.date().isoformat() != d["ingest_date"]:
                raise ValueError("input:batch_time_date_mismatch")
    return sorted(descriptors, key=lambda d: (d["ingest_date"], d["batch_id"], d["logical_path"]))


def prepare_batches(descriptors, args):
    """Bounded driver staging: one outcome per physical line, including blanks."""
    outcomes = []
    for batch in descriptors:
        hasher = hashlib.sha256()
        byte_count = 0
        with batch["path"].open("rb") as stream:
            line_number = 0
            while True:
                line = stream.readline(args.max_line_bytes + 1)
                if not line:
                    break
                line_number += 1
                byte_count += len(line)
                if len(line) > args.max_line_bytes or byte_count > batch["bytes"]:
                    # Abort before writes; never truncate oversized source evidence.
                    raise ValueError("input:line_or_file_byte_cap_batch_aborted")
                if line_number > args.max_lines or len(outcomes) >= args.max_total_lines:
                    raise ValueError("input:physical_line_cap_batch_aborted")
                hasher.update(line)
                identity = ["observation-pilot-v2", batch["source"], batch["category"], batch["ingest_date"],
                            batch["batch_id"], batch["logical_path"], batch["sha256"], line_number]
                observation = {"observation_id": digest(identity), "identity_tuple": identity,
                               "source": batch["source"], "source_category": batch["category"],
                               "ingest_date": batch["ingest_date"], "batch_id": batch["batch_id"],
                               "logical_path": batch["logical_path"], "input_sha256": batch["sha256"],
                               "line_number": line_number, "raw_line_sha256": hashlib.sha256(line).hexdigest(),
                               "raw_line_base64": base64.b64encode(line).decode("ascii"),
                               "product": None, "issues": [], "mapping": (0, 0),
                               "duplicate_of": None, "candidate_key": None, "event": None}
                try:
                    raw = strict_json(line.decode("utf-8"))
                    if not isinstance(raw, dict):
                        raise ValueError("json:object_required")
                except (ValueError, UnicodeError, RecursionError) as exc:
                    detail = str(exc) if str(exc).startswith("json:") else "json:invalid_line"
                    observation.update(status="parse_failure", issues=[detail])
                else:
                    observation["raw"] = raw
                    try:
                        if raw.get("source") != batch["source"] or raw.get("category") != batch["category"]:
                            raise ValueError("input:source_category_mismatch")
                        product, issues, mapping = normalize(raw)
                        observation.update(product=product, issues=issues, mapping=mapping, status="retained")
                    except (ValueError, TypeError, InvalidOperation, RecursionError) as exc:
                        observation.update(status="quarantined", issues=[str(exc)])
                outcomes.append(observation)
                observation["normalization_issues"] = list(observation["issues"])
        if hasher.hexdigest() != batch["sha256"] or byte_count != batch["bytes"]:
            raise ValueError("input:changed_during_read_batch_aborted")
    ids = [o["observation_id"] for o in outcomes]
    if len(ids) != len(set(ids)):
        raise ValueError("observation:hash_collision_or_duplicate_identity")
    return outcomes


def quality_report(outcomes, descriptors, current):
    """Record counts and overlapping issue occurrences have separate denominators."""
    def summarize(rows):
        eligible = [o for o in rows if o["status"] == "retained"]
        statuses = Counter(o["status"] for o in rows)
        issues = Counter(issue for o in rows for issue in o["issues"])
        mapped = sum(o["mapping"][0] for o in eligible)
        paths = sum(o["mapping"][1] for o in eligible)
        categories = sum(o["product"]["category"] is not None for o in eligible)
        return {"total_input_records": len(rows), "valid_records": sum(not o["issues"] for o in eligible),
                "valid_records_with_warnings": sum(bool(o["issues"]) for o in eligible),
                "quarantined_records": statuses["quarantined"], "parse_failures": statuses["parse_failure"],
                "duplicate_records_within_batches": sum(o["duplicate_of"] is not None for o in rows),
                "repeated_observations_across_batches": sum(o["event"] == "UNCHANGED" for o in rows),
                "identity_conflict_records": sum(o.get("identity_status") == "CONFLICT" for o in rows),
                "identity_review_records": sum(o.get("identity_status") == "REVIEW" for o in rows),
                "first_seen_records": sum(o["event"] == "FIRST_SEEN" for o in rows),
                "changed_records": sum(o["event"] in ("PRICE_CHANGED", "SPEC_CHANGED", "OTHER_FIELDS_CHANGED", "MULTIPLE_FIELDS_CHANGED") for o in rows),
                "price_change_records": sum("price" in o.get("changed_fields", []) for o in rows),
                "specification_change_records": sum("specifications" in o.get("changed_fields", []) for o in rows),
                "issue_occurrences": sum(issues.values()), "issue_counts": dict(sorted(issues.items())),
                "category_mapping": {"mapped_records": categories, "eligible_records": len(eligible),
                                     "coverage": categories / len(eligible) if eligible else None},
                "specification_mapping": {"recognized_paths": mapped, "total_paths": paths,
                                          "coverage": mapped / paths if paths else None,
                                          "raw_values_retained_in_unmapped": True},
                "null_rates": {k: {"null_records": sum(o["product"][k] is None for o in eligible),
                                   "eligible_records": len(eligible),
                                   "rate": sum(o["product"][k] is None for o in eligible) / len(eligible) if eligible else None}
                               for k in IMPORTANT_FIELDS},
                "price_anomaly_records": sum(any(i in ("price:zero_semantics_unknown", "price:above_original") or
                                                 (o["status"] == "quarantined" and i.startswith(("price:", "original_price:")))
                                                 for i in o["issues"]) for o in rows)}
    grouped = defaultdict(list)
    for o in outcomes:
        grouped[(o["logical_path"], o["input_sha256"])].append(o)
    return {"transformation_version": VERSION, "mode": "dry_run_preparation",
            "counts_scope": "selected_inputs_only_not_persisted_catalog",
            "identity_policy_scopes": [list(scope) for scope in sorted(VERIFIED_IDENTITY_POLICIES)],
            "current_publication_note": "No verified source policy means history only; current publication requires reviewed evidence",
            "review_examples": [{k: o[k] for k in ("observation_id", "logical_path", "line_number", "issues")}
                                for o in outcomes if o["issues"]][:20],
            "summary": summarize(outcomes), "current_listing_candidates": len(current),
            "batches": [{"logical_path": b["logical_path"], "sha256": b["sha256"],
                         "ingest_date": b["ingest_date"], "batch_id": b["batch_id"],
                         **summarize(grouped[(b["logical_path"], b["sha256"])])} for b in descriptors]}


def batch_key(descriptor):
    return digest(["batch-v3", descriptor["source"], descriptor["ingest_date"], descriptor["batch_id"]])


def normalized_identity_url(value):
    """Candidate normalization only; preserve path/query/encoding and variants."""
    if not isinstance(value, str) or not value or value != value.strip():
        return None
    try:
        parts = urlsplit(value)
        if parts.scheme.lower() not in ("http", "https") or not parts.hostname or parts.username or parts.password:
            return None
        # Validate port, retain explicit port and query; never drop variant params.
        parts.port
        return parts._replace(scheme=parts.scheme.lower(), netloc=parts.netloc.lower(), fragment="").geturl()
    except ValueError:
        return None


def resolve_listing_identity(observation):
    """A verified stable identifier is sufficient; SKU changes don't change it.

    Unverified methods provide review references only. They never populate
    listing_id, regardless of repetition or apparent uniqueness in local samples.
    """
    raw = observation["raw"]
    scope = (raw["source"], raw["marketplace"])
    policy = VERIFIED_IDENTITY_POLICIES.get(scope, {})
    values = {"item_id": raw["item_id"], "sku": raw["sku"],
              "product_url": normalized_identity_url(raw["product_url"])}
    methods = policy.get("methods", ()) if policy.get("evidence") else ()
    for method in ("item_id", "product_url", "sku"):
        value = values[method]
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        if method not in methods:
            continue
        return {"listing_id": digest(["listing-v3", *scope, method, value]),
                "identity_status": "VERIFIED", "identity_method": method,
                "identity_value": stable_json(value), "supporting_evidence": policy["evidence"]}
    return {"listing_id": None, "identity_status": "REVIEW", "identity_method": None,
            "identity_value": None, "supporting_evidence": "supplier_identifier_uniqueness_and_stability_unverified"}


def build_candidate_history(outcomes):
    """Resolve identities then recompute history by crawl time, never ingest order.

    Call with the bounded union of persisted and incoming observations. Immutable
    observations are separate from recomputable event annotations. Ties with
    different states, uncertain times and conflicting identities cannot publish.
    """
    exact, groups, anchors = {}, defaultdict(list), defaultdict(list)
    for o in outcomes:
        o.update(listing_id=None, identity_status="NOT_APPLICABLE", event=None,
                 changed_fields=[], previous_observation_id=None, duplicate_of=None)
        o["issues"] = list(o["normalization_issues"])
        if o["status"] != "retained":
            continue
        raw = o["raw"]
        o.update(resolve_listing_identity(o))
        scope = (raw["source"], raw["marketplace"])
        key = (batch_key(o), digest(raw))
        if key in exact:
            o["duplicate_of"] = exact[key]
        else:
            exact[key] = o["observation_id"]
        o["state_hash"] = digest({k: raw[k] for k in FIELDS if k != "crawler_at"})
        # All available anchors remain evidence. SKU is not assumed unique.
        url = normalized_identity_url(raw["product_url"])
        for method, value in (("item_id", raw["item_id"]), ("product_url", url)):
            if value is not None and value != "":
                anchors[(*scope, method, digest(value))].append(o)
        if o["listing_id"] is None:
            o["issues"].append("identity:verification_evidence_missing")
            o["event"] = "IDENTITY_REVIEW"
        else:
            groups[o["listing_id"]].append(o)
    # A URL shared by different native IDs is variant/identity evidence requiring
    # review, including when neither ID has been verified. Changes of URL for a
    # stable verified native ID are allowed unless the new URL contradicts IDs.
    conflict_ids = set()
    for anchor, rows in anchors.items():
        if anchor[2] != "product_url":
            continue
        ids = {digest(o["raw"]["item_id"]) for o in rows if o["raw"]["item_id"] not in (None, "")}
        listings = {o["listing_id"] for o in rows if o["listing_id"] is not None}
        if len(ids) > 1 or len(listings) > 1:
            conflict_ids.update(o["observation_id"] for o in rows)
    blocked_listings = {o["listing_id"] for o in outcomes if o["observation_id"] in conflict_ids and o["listing_id"]}
    current = {}
    for o in outcomes:
        if o["observation_id"] in conflict_ids or o["listing_id"] in blocked_listings:
            o["identity_status"] = "CONFLICT"
            o["event"] = "IDENTITY_CONFLICT"
            o["issues"].append("identity:conflicting_evidence")
    for listing, rows in groups.items():
        if listing in blocked_listings:
            continue
        batch_states = defaultdict(set)
        for o in rows:
            batch_states[batch_key(o)].add(o["state_hash"])
        if any(len(states) > 1 for states in batch_states.values()):
            # A stable ID doesn't justify choosing among conflicting variants or
            # states inside a crawl. A changed SKU in a later batch is allowed.
            for o in rows:
                o.update(identity_status="CONFLICT", event="IDENTITY_CONFLICT")
                o["issues"].append("identity:multiple_states_within_batch")
            continue
        times = defaultdict(list)
        for o in rows:
            times[o["product"]["crawler_at"]].append(o)
        if None in times or any(len({o["state_hash"] for o in tied}) > 1 for tied in times.values()):
            for o in rows:
                o["event"] = "ORDER_REVIEW"
                o["issues"].append("history:timestamp_missing_or_conflicting_tie")
            continue
        previous = None
        for stamp in sorted(times):
            tied = sorted(times[stamp], key=lambda o: o["observation_id"])
            for o in tied:
                if previous is None:
                    o["event"] = "FIRST_SEEN"
                else:
                    changed = [k for k in FIELDS if k != "crawler_at" and digest(o["raw"][k]) != digest(previous["raw"][k])]
                    o["changed_fields"] = changed
                    o["previous_observation_id"] = previous["observation_id"]
                    kinds = ({"price"} if any(k in changed for k in ("price", "original_price", "discount_percent", "currency")) else set())
                    if "specifications" in changed:
                        kinds.add("spec")
                    if any(k not in ("price", "original_price", "discount_percent", "currency", "specifications") for k in changed):
                        kinds.add("other")
                    o["event"] = ("UNCHANGED" if not kinds else "MULTIPLE_FIELDS_CHANGED" if len(kinds) > 1 else
                                  {"price": "PRICE_CHANGED", "spec": "SPEC_CHANGED", "other": "OTHER_FIELDS_CHANGED"}[next(iter(kinds))])
            # Equal states at the same instant have no asserted internal order.
            previous = tied[0]
        current[listing] = previous
    # The 22-field projection must also be injective across authoritative keys.
    projections = defaultdict(list)
    for listing, o in current.items():
        projections[digest(o["product"])].append(listing)
    for listings in projections.values():
        if len(listings) > 1:
            for listing in listings:
                current.pop(listing)
                for o in groups[listing]:
                    o.update(identity_status="CONFLICT", event="IDENTITY_CONFLICT")
                    o["issues"].append("identity:canonical_projection_collision")
    for o in outcomes:
        o["issues"] = sorted(set(o["issues"]))
    return current


# One physical Iceberg table is the commit boundary for all logical tables.
# record_key is internal: products is strictly SELECT product.* (22 columns).
# registry/current share a listing_id key, so no MERGE on names, URLs or all 22
# projected values is required. Conflicted current rows are hidden, never deleted
# merely because a later crawl omitted them. Views must be provisioned separately.
STORE_SCHEMA = T.StructType([
    T.StructField("record_type", T.StringType(), False),
    T.StructField("record_key", T.StringType(), False),
    T.StructField("batch_key", T.StringType(), False),
    T.StructField("transformation_version", T.StringType(), False),
    T.StructField("payload_hash", T.StringType(), False),
    T.StructField("payload_json", T.StringType(), False),
    T.StructField("product", SCHEMA),
])


def logical_views():
    """Proposed durable projection contract; definitions are never executed.

    Iceberg 1.10 HadoopCatalog has no ViewCatalog implementation. Therefore the
    present local catalog cannot provision these durable views. A supported
    serving/projection contract is a prerequisite, not a reason to silently use
    ephemeral views or independently materialized, non-atomic product tables.
    """
    def meta(name):
        return "get_json_object(payload_json, '$." + name + "') AS " + name
    def projection(kind, names, extra=()):
        return "SELECT " + ", ".join([meta(n) for n in names] + list(extra)) + " FROM " + STORE + " WHERE record_type = '" + kind + "'"
    return {
        "silver_products": "SELECT product.* FROM " + STORE + " WHERE record_type = 'CURRENT' AND get_json_object(payload_json, '$.publication_eligible') = 'true'",
        "silver_product_registry": projection("REGISTRY", (
            "listing_id", "source", "marketplace", "identity_method", "identity_value",
            "identity_status", "supporting_evidence", "first_seen_at", "last_seen_at")),
        "silver_product_history": projection("HISTORY", (
            "observation_id", "listing_id", "source", "ingest_date", "batch_id", "observation_status",
            "event_type", "previous_observation_id", "product_state_hash", "logical_path", "input_sha256"), (
                "product.crawler_at AS crawler_at", "product AS canonical_product_snapshot",
                "from_json(get_json_object(payload_json, '$.changed_fields'), 'array<string>') AS changed_fields",
                "get_json_object(payload_json, '$.line_number') AS source_line_number")),
        "silver_quality_events": projection("QUALITY", (
            "event_id", "observation_id", "source", "batch_id", "issue_code", "severity", "processing_status", "evidence_reference")),
        "silver_batch_ledger": projection("LEDGER", (
            "batch_key", "source", "ingest_date", "batch_id", "input_sha256", "logical_path", "transformation_version",
            "processing_status", "publication_status", "record_counts", "content_identity")),
    }


def store_record(kind, key, batch, metadata, product=None):
    return {"record_type": kind, "record_key": key, "batch_key": batch,
            "transformation_version": VERSION, "payload_hash": digest([kind, key, batch, metadata, product]),
            "payload_json": stable_json(metadata), "product": product}


def observation_record(o):
    fields = ("observation_id", "identity_tuple", "source", "source_category", "ingest_date", "batch_id",
              "logical_path", "input_sha256", "line_number", "raw_line_sha256", "raw_line_base64",
              "status", "normalization_issues", "mapping")
    return store_record("OBSERVATION", o["observation_id"], batch_key(o), {k: o[k] for k in fields}, o["product"])


def hydrate_observation(record):
    o = strict_json(record["payload_json"])
    o["product"] = record["product"]
    o.update(issues=list(o["normalization_issues"]), candidate_key=None, event=None, duplicate_of=None)
    if o["status"] == "retained":
        o["raw"] = strict_json(base64.b64decode(o["raw_line_base64"], validate=True).decode("utf-8"))
    if observation_record(o)["payload_hash"] != record["payload_hash"]:
        raise RuntimeError("recovery:immutable_observation_mismatch")
    return o


def combine_observations(existing, incoming, descriptors):
    """Batch identity is immutable across paths, content and transformations."""
    ledgers = {r["record_key"]: strict_json(r["payload_json"]) for r in existing if r["record_type"] == "LEDGER"}
    for descriptor in descriptors:
        old = ledgers.get(batch_key(descriptor))
        expected = digest([descriptor["sha256"], descriptor["logical_path"], VERSION])
        if old and old["content_identity"] != expected:
            raise RuntimeError("batch:identity_content_or_transformation_conflict")
    combined = {r["record_key"]: hydrate_observation(r) for r in existing if r["record_type"] == "OBSERVATION"}
    for o in incoming:
        old = combined.get(o["observation_id"])
        if old and observation_record(old)["payload_hash"] != observation_record(o)["payload_hash"]:
            raise RuntimeError("observation:immutable_content_conflict")
        combined[o["observation_id"]] = o
    if len(combined) > MAX_TOTAL_LINES:
        raise RuntimeError("history:bounded_pilot_capacity_exceeded")
    return sorted(combined.values(), key=lambda o: (o["ingest_date"], o["batch_id"], o["logical_path"], o["line_number"]))


def evaluate_quality_gates(outcomes):
    counts = Counter(o["status"] for o in outcomes)
    if set(counts) - {"retained", "quarantined", "parse_failure"} or sum(counts.values()) != len(outcomes):
        raise RuntimeError("gate:terminal_outcome_accounting_failed")
    if len({o["observation_id"] for o in outcomes}) != len(outcomes):
        raise RuntimeError("gate:observation_identity_collision")
    # No unapproved percentage threshold. Row-level conflicts and parse failures
    # are preserved; only independently verified, ordered rows may become current.
    return {"fatal_integrity_gate": "PASSED", "record_counts": dict(counts),
            "numeric_business_thresholds": "NOT_APPROVED_NOT_APPLIED"}


def publication_plan(outcomes, descriptors, existing):
    """Rebuild derived annotations over bounded persisted+incoming observations.

    HISTORY is updateable for late-arrival event reconciliation; OBSERVATION is
    immutable evidence. COMMITTED ledger entries are reconciled on every retry;
    only a separate verified acknowledgement advances them to PUBLISHED.
    """
    current = build_candidate_history(outcomes)
    evaluate_quality_gates(outcomes)
    plan = {}

    def put(record):
        key = (record["record_type"], record["record_key"])
        if key in plan and plan[key]["payload_hash"] != record["payload_hash"]:
            raise RuntimeError("plan:logical_key_collision")
        plan[key] = record

    by_batch, by_listing = defaultdict(list), defaultdict(list)
    for o in outcomes:
        put(observation_record(o))
        by_batch[batch_key(o)].append(o)
        if o["status"] == "retained":
            metadata = {k: o[k] for k in ("observation_id", "listing_id", "source", "ingest_date", "batch_id",
                                         "changed_fields", "previous_observation_id", "logical_path", "input_sha256", "line_number")}
            metadata.update(event_type=o["event"], product_state_hash=o["state_hash"],
                            observation_status="IDENTITY_QUARANTINED" if o["identity_status"] == "CONFLICT" else
                            "IDENTITY_REVIEW" if o["listing_id"] is None else "ORDER_REVIEW" if o["event"] == "ORDER_REVIEW" else "VALID")
            put(store_record("HISTORY", o["observation_id"], batch_key(o), metadata, o["product"]))
            if o["listing_id"]:
                by_listing[o["listing_id"]].append(o)
        for issue in o["issues"]:
            event_id = digest(["quality-v3", o["observation_id"], issue])
            metadata = {"event_id": event_id, "observation_id": o["observation_id"], "source": o["source"],
                        "batch_id": o["batch_id"], "issue_code": issue,
                        "severity": "ERROR" if o["status"] != "retained" or o["identity_status"] == "CONFLICT" else "WARNING",
                        "processing_status": "QUARANTINED" if o["status"] != "retained" or o["identity_status"] == "CONFLICT" else "REVIEW",
                        "evidence_reference": o["observation_id"]}
            put(store_record("QUALITY", event_id, batch_key(o), metadata))
    for listing, rows in by_listing.items():
        sample = rows[0]
        stamps = [o["product"]["crawler_at"] for o in rows if o["product"]["crawler_at"] is not None]
        metadata = {k: sample[k] for k in ("listing_id", "identity_method", "identity_value", "supporting_evidence")}
        metadata.update(source=sample["source"], marketplace=sample["product"]["marketplace"],
                        identity_status="CONFLICT" if any(o["identity_status"] == "CONFLICT" for o in rows) else "VERIFIED",
                        first_seen_at=min(stamps).isoformat() if stamps else None,
                        last_seen_at=max(stamps).isoformat() if stamps else None)
        put(store_record("REGISTRY", listing, "", metadata))
    # Retain previous keys with an explicit hidden/quarantined state on conflict.
    old_current = {r["record_key"] for r in existing if r["record_type"] == "CURRENT"}
    for listing in sorted(set(current) | old_current):
        o = current.get(listing)
        metadata = {"listing_id": listing, "publication_eligible": o is not None,
                    "observation_id": o["observation_id"] if o else None,
                    "publication_status": "ELIGIBLE" if o else "QUARANTINED_IDENTITY_OR_ORDER"}
        put(store_record("CURRENT", listing, batch_key(o) if o else "", metadata, o["product"] if o else None))
    ledgers = {r["record_key"]: strict_json(r["payload_json"]) for r in existing if r["record_type"] == "LEDGER"}
    for descriptor in descriptors:
        key = batch_key(descriptor)
        ledgers[key] = {"batch_key": key, "source": descriptor["source"], "ingest_date": descriptor["ingest_date"],
                        "batch_id": descriptor["batch_id"], "input_sha256": descriptor["sha256"], "logical_path": descriptor["logical_path"],
                        "transformation_version": VERSION, "content_identity": digest([descriptor["sha256"], descriptor["logical_path"], VERSION]),
                        "processing_status": "COMMITTED", "publication_status": "AWAITING_RECONCILIATION"}
    for key, metadata in ledgers.items():
        metadata = dict(metadata, record_counts=dict(Counter(o["status"] for o in by_batch[key])),
                        processing_status="COMMITTED", publication_status="AWAITING_RECONCILIATION")
        put(store_record("LEDGER", key, key, metadata))
    if set(by_batch) - set(ledgers):
        raise RuntimeError("recovery:orphan_observations_without_ledger")
    # Old quality events are immutable issue evidence, even if annotation changes.
    for record in existing:
        if record["record_type"] == "QUALITY" and ("QUALITY", record["record_key"]) not in plan:
            put(record)
    if len(plan) > MAX_STORE_ROWS:
        raise RuntimeError("plan:bounded_store_capacity_exceeded")
    return plan, current


@contextmanager
def local_publisher_lock():
    """Linux driver lock over a preprovisioned shared local warehouse inode.

    Every local publisher must use this exact bind-mounted path. Advisory flock
    excludes cooperating processes/containers sharing this inode; it is not an
    Ozone/distributed lock. Crashes release the OS lock. Never unlink the sentinel
    (including after crashes), steal an active lock, or time out its owner.
    """
    if os.name != "posix":
        raise RuntimeError("lock:linux_local_driver_required")
    import fcntl
    path = Path(LOCAL_LOCK)
    if any(p.is_symlink() for p in (path, *path.parents)) or path.resolve() != path:
        raise RuntimeError("lock:linked_or_unsafe_path")
    # No O_CREAT: provisioning a shared sentinel is an explicit prerequisite.
    descriptor = os.open(str(path), os.O_RDWR | os.O_NOFOLLOW)
    locked = False
    try:
        stat = os.fstat(descriptor)
        if not path.is_file() or stat.st_nlink != 1:
            raise RuntimeError("lock:regular_single_link_sentinel_required")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("lock:publisher_already_active") from exc
        locked = True
        if (path.stat().st_dev, path.stat().st_ino) != (stat.st_dev, stat.st_ino):
            raise RuntimeError("lock:sentinel_replaced")
        yield
        if (path.stat().st_dev, path.stat().st_ino) != (stat.st_dev, stat.st_ino):
            raise RuntimeError("lock:sentinel_replaced_reconciliation_required")
    finally:
        if locked:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def check_publication_prerequisites(spark):
    """Read-only preflight. No CREATE, DROP, migration or config modification."""
    if spark.conf.get("spark.sql.catalog.silver_local", "") != "org.apache.iceberg.spark.SparkCatalog":
        raise RuntimeError("catalog:iceberg_spark_catalog_required")
    if spark.conf.get("spark.sql.catalog.silver_local.type", "") != "hadoop":
        raise RuntimeError("catalog:local_hadoop_required")
    if spark.conf.get("spark.sql.catalog.silver_local.warehouse", "").rstrip("/") not in (
            "/lakehouse/warehouse", "file:/lakehouse/warehouse", "file:///lakehouse/warehouse"):
        raise RuntimeError("catalog:approved_local_warehouse_required")
    if not spark.catalog.tableExists(STORE):
        raise RuntimeError("prerequisite:provision_v3_store_and_five_logical_views_separately")
    description = {r["col_name"].strip(): r["data_type"].strip() for r in spark.sql("DESCRIBE TABLE EXTENDED " + STORE).take(100)}
    if description.get("Provider", "").lower() != "iceberg":
        raise RuntimeError("prerequisite:store_must_be_iceberg")
    if spark.table(STORE).schema != STORE_SCHEMA:
        raise RuntimeError("prerequisite:incompatible_store_schema_migration_required")
    location = description.get("Location", "")
    local_location = urlsplit(location)
    if local_location.scheme not in ("", "file") or local_location.netloc:
        raise RuntimeError("catalog:nonlocal_store_location")
    if not Path(local_location.path).resolve().is_relative_to(Path("/lakehouse/warehouse").resolve()):
        raise RuntimeError("catalog:store_location_outside_local_warehouse")
    properties = {r["key"]: r["value"] for r in spark.sql("SHOW TBLPROPERTIES " + STORE).take(100)}
    required = {"silver.transformation_version": VERSION, "silver.identity_policy_hash": digest(VERIFIED_IDENTITY_POLICIES),
                "silver.publication_protocol": "atomic-store-v3-local-flock", "format-version": "2"}
    if any(properties.get(k) != v for k, v in required.items()):
        raise RuntimeError("prerequisite:store_protocol_version_or_policy_mismatch")
    for name, query in logical_views().items():
        qualified = "silver_local.silver_test." + name
        if not spark.catalog.tableExists(qualified):
            raise RuntimeError("prerequisite:missing_logical_view:" + name +
                               ":configured_HadoopCatalog_has_no_durable_view_support")
        info = {r["col_name"].strip(): r["data_type"].strip() for r in spark.sql("DESCRIBE TABLE EXTENDED " + qualified).take(100)}
        normalize_sql = lambda text: " ".join(text.strip().rstrip(";").split())
        if info.get("Type", "").upper() != "VIEW" or normalize_sql(info.get("View Text", "")) != normalize_sql(query):
            raise RuntimeError("prerequisite:incompatible_logical_view:" + name)
    if spark.table("silver_local.silver_test.silver_products").columns != FIELDS:
        raise RuntimeError("prerequisite:products_must_have_exactly_22_fields")


def read_publication_store(spark):
    """Whole-store inspection is deliberately limited to this tiny local pilot.

    Refuse larger stores instead of an unbounded collect; production must replace
    this with scoped distributed reconciliation and production coordination.
    """
    budget = spark.sql("SELECT count(*) AS row_count, coalesce(sum(length(encode(payload_json, 'UTF-8')) + "
                       "coalesce(length(encode(to_json(product), 'UTF-8')), 0)), 0) AS payload_bytes FROM " + STORE).take(1)[0]
    if budget["row_count"] > MAX_STORE_ROWS or budget["payload_bytes"] > MAX_TOTAL_BYTES * 4:
        raise RuntimeError("store:pilot_row_or_byte_limit_exceeded")
    rows = spark.table(STORE).take(MAX_STORE_ROWS + 1)
    if len(rows) != budget["row_count"]:
        raise RuntimeError("store:changed_during_locked_read")
    records = [r.asDict(recursive=True) for r in rows]
    if sum(len(r["payload_json"].encode("utf-8")) for r in records) > MAX_TOTAL_BYTES * 4:
        raise RuntimeError("store:pilot_payload_limit_exceeded")
    keys = set()
    for r in records:
        key = (r["record_type"], r["record_key"])
        if key in keys or r["record_type"] not in {"OBSERVATION", "HISTORY", "REGISTRY", "CURRENT", "QUALITY", "LEDGER"}:
            raise RuntimeError("recovery:duplicate_or_unknown_store_key")
        keys.add(key)
        metadata = strict_json(r["payload_json"])
        expected = store_record(r["record_type"], r["record_key"], r["batch_key"], metadata, r["product"])
        if r["transformation_version"] != VERSION or expected["payload_hash"] != r["payload_hash"]:
            raise RuntimeError("recovery:store_content_or_version_mismatch")
        if r["record_type"] == "LEDGER" and metadata["processing_status"] not in ("COMMITTED", "PUBLISHED"):
            raise RuntimeError("recovery:unsupported_ledger_state")
    return records


def merge_store(spark, records):
    """A single Iceberg commit changes all related logical tables together."""
    if not records:
        return
    rows = []
    for r in records:
        values = [r[k] for k in STORE_SCHEMA.fieldNames()]
        if r["product"] is not None:
            values[-1] = tuple(r["product"][k] for k in FIELDS)
        rows.append(tuple(values))
    spark.createDataFrame(rows, STORE_SCHEMA).createOrReplaceTempView("silver_publication_stage_v3")
    try:
        spark.sql("MERGE INTO " + STORE + " t USING silver_publication_stage_v3 s "
                  "ON t.record_type = s.record_type AND t.record_key = s.record_key "
                  "WHEN MATCHED AND t.payload_hash <> s.payload_hash THEN UPDATE SET * "
                  "WHEN NOT MATCHED THEN INSERT *")
    finally:
        spark.catalog.dropTempView("silver_publication_stage_v3")


def reconcile_store(spark, plan):
    actual = {(r["record_type"], r["record_key"]): r for r in read_publication_store(spark)}
    if set(actual) != set(plan) or any(actual[k]["payload_hash"] != v["payload_hash"] for k, v in plan.items()):
        raise RuntimeError("reconciliation:store_does_not_match_publication_plan")
    return actual


def verify_inputs_before_commit(descriptors):
    for descriptor in descriptors:
        hasher = hashlib.sha256()
        size = 0
        with descriptor["path"].open("rb") as stream:
            while True:
                block = stream.read(65536)
                if not block:
                    break
                size += len(block)
                if size > descriptor["bytes"]:
                    raise RuntimeError("input:changed_before_publication")
                hasher.update(block)
        if size != descriptor["bytes"] or hasher.hexdigest() != descriptor["sha256"]:
            raise RuntimeError("input:changed_before_publication")


def merge_outcomes(spark, incoming, descriptors):
    """Recover/reconcile COMMITTED work, then acknowledge PUBLISHED.

    If a commit result is unknown, raise and do not claim success. The next locked
    attempt reads authoritative store state and deterministically rebuilds the
    plan. Never attempt rollback by deleting history. Changes to immutable source
    observations or batch content fail before any commit.
    """
    with local_publisher_lock():
        check_publication_prerequisites(spark)
        existing = read_publication_store(spark)
        combined = combine_observations(existing, incoming, descriptors)
        plan, current = publication_plan(combined, descriptors, existing)
        previous = {(r["record_type"], r["record_key"]): r for r in existing}
        # Rebuild-and-compare is also recovery validation. Orphans in any logical
        # table cannot be repaired by silently dropping unrelated existing rows.
        if set(previous) - set(plan):
            raise RuntimeError("recovery:unexplained_existing_store_records")
        # A published ledger is valid only if every derived row still reconciles.
        unchanged = set(previous) == set(plan) and all(
            previous[k]["payload_hash"] == r["payload_hash"] for k, r in plan.items() if k[0] != "LEDGER")
        ledger_published = all(strict_json(r["payload_json"])["processing_status"] == "PUBLISHED"
                               for r in existing if r["record_type"] == "LEDGER")
        if unchanged and ledger_published:
            for key in plan:
                if key[0] == "LEDGER":
                    published = strict_json(plan[key]["payload_json"])
                    published.update(processing_status="PUBLISHED", publication_status="RECONCILED")
                    if store_record("LEDGER", key[1], key[1], published)["payload_hash"] != previous[key]["payload_hash"]:
                        raise RuntimeError("reconciliation:published_ledger_counts_or_content_mismatch")
                    plan[key] = previous[key]
            reconcile_store(spark, plan)
            return {"status": "IDEMPOTENT_RECONCILED", "current_listings": len(current)}
        verify_inputs_before_commit(descriptors)
        merge_store(spark, list(plan.values()))
        reconcile_store(spark, plan)
        acknowledgements = []
        for key, r in list(plan.items()):
            if key[0] == "LEDGER":
                metadata = strict_json(r["payload_json"])
                metadata.update(processing_status="PUBLISHED", publication_status="RECONCILED")
                published = store_record("LEDGER", key[1], key[1], metadata)
                plan[key] = published
                acknowledgements.append(published)
        merge_store(spark, acknowledgements)
        reconcile_store(spark, plan)
        return {"status": "PUBLISHED_RECONCILED", "current_listings": len(current),
                "history_observations": sum(o["status"] == "retained" for o in combined)}


def preview_json(value):
    """JSON for inspection: Decimal stays a JSON number without float conversion.

    stable_json is intentionally left unchanged: its tagged Decimal encoding is
    part of existing hashing/evidence behavior, not the preview product schema.
    """
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("preview:nonfinite_decimal")
        return str(value)
    if isinstance(value, datetime):
        # Normalization already guarantees naive canonical timestamps are UTC.
        stamp = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
        return json.dumps(stamp.isoformat(timespec="microseconds"))
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("preview:json_object_keys_must_be_strings")
        return "{" + ",".join(json.dumps(key, ensure_ascii=False) + ":" + preview_json(item)
                              for key, item in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(preview_json(item) for item in value) + "]"
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def preview_csv_cell(value):
    """CSV NULL is \\N; a literal leading backslash is escaped with another.

    Numbers retain their exact decimal text. Nested cells are JSON. Read CSV as
    strings and decode this NULL convention to avoid notebook type inference.
    """
    if value is None:
        return "\\N"
    if isinstance(value, str):
        return "\\" + value if value.startswith("\\") else value
    return preview_json(value)


def specification_preview_rows(outcomes):
    """One row per typed attribute value or raw/unmapped path; no new mapping.

    The normalizer deliberately retains mapped source values in unmapped too.
    raw_also_mapped makes that overlap explicit; coverage counts are copied from
    the existing observation and are not recalculated by this exporter.
    """
    for o in outcomes:
        if o["status"] != "retained":
            continue
        common = {"observation_id": o["observation_id"], "source": o["source"],
                  "logical_path": o["logical_path"], "line_number": o["line_number"],
                  "identity_status": o["identity_status"], "recognized_paths": o["mapping"][0],
                  "total_paths": o["mapping"][1]}
        specs = o["product"]["specifications"]
        if not specs or not (specs["attributes"] or specs["unmapped"]):
            yield dict(common, mapping_status="NULL" if specs is None else "EMPTY")
            continue
        mapped_paths = set()
        for attribute, values in sorted(specs["attributes"].items()):
            for value in values:
                mapped_paths.update(value["raw_paths"])
                yield dict(common, mapping_status="ATTRIBUTE", attribute=attribute, **value)
        for path, raw_json in sorted(specs["unmapped"].items()):
            yield dict(common, mapping_status="RAW_RETAINED", raw_paths=[path],
                       raw_value_json=raw_json, raw_also_mapped=path in mapped_paths)


def export_preview(outcomes, plan, report):
    """Publish a complete preview directory using one same-filesystem rename.

    Existing directories/files are refused, including an empty preview directory.
    No cleanup of previous exports and no Iceberg access. On export failure only
    this attempt's temporary directory is cleaned up. Export inputs are already
    bounded by prepare_batches/publication_plan; rows stream to the five files.
    """
    destination = Path("/opt/silver/reports/silver_preview")
    if destination.exists() or destination.is_symlink():
        raise FileExistsError("preview:destination_exists_no_overwrite:" + str(destination))
    if any(path.is_symlink() for path in destination.parents):
        raise ValueError("preview:symlinked_report_directory")
    destination.parent.mkdir(parents=True, exist_ok=True)

    def write_jsonl(path, rows):
        with path.open("x", encoding="utf-8", newline="\n") as stream:
            for row in rows:
                stream.write(preview_json(row) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    def write_csv(path, columns, rows):
        with path.open("x", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
            writer.writeheader()
            for row in rows:
                writer.writerow({column: preview_csv_cell(row.get(column)) for column in columns})
            stream.flush()
            os.fsync(stream.fileno())

    def history_rows():
        for o in outcomes:
            if o["status"] == "retained":
                metadata = strict_json(plan[("HISTORY", o["observation_id"])]["payload_json"])
                yield dict(metadata, identity_status=o["identity_status"], publication_status="PREVIEW_ONLY",
                           crawler_at=o["product"]["crawler_at"], issue_codes=o["issues"],
                           duplicate_of=o["duplicate_of"], raw_line_sha256=o["raw_line_sha256"],
                           canonical_product_snapshot=o["product"])

    def identity_rows():
        for o in outcomes:
            if o.get("identity_status") in ("REVIEW", "CONFLICT"):
                yield {"observation_id": o["observation_id"], "listing_id": o["listing_id"],
                       "identity_status": o["identity_status"], "publication_status": "PREVIEW_ONLY",
                       "source": o["source"], "marketplace": o["product"]["marketplace"],
                       "batch_id": o["batch_id"], "logical_path": o["logical_path"], "line_number": o["line_number"],
                       **{key: o["raw"][key] for key in ("item_id", "sku", "product_url")}, "issue_codes": o["issues"]}

    with tempfile.TemporaryDirectory(prefix=".silver_preview-", dir=destination.parent) as staging:
        directory = Path(staging)
        # Retain existing exact-duplicate handling for products; history includes
        # every valid physical observation, including these duplicate products.
        products = ({field: o["product"][field] for field in FIELDS} for o in outcomes
                    if o["status"] == "retained" and o["duplicate_of"] is None)
        write_jsonl(directory / "products_preview.jsonl", products)
        write_jsonl(directory / "history_preview.jsonl", history_rows())
        write_csv(directory / "identity_review.csv", (
            "observation_id", "listing_id", "identity_status", "publication_status", "source", "marketplace",
            "batch_id", "logical_path", "line_number", "item_id", "sku", "product_url", "issue_codes"), identity_rows())
        with (directory / "quality_report.json").open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(preview_json(report) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        write_csv(directory / "specifications_coverage.csv", (
            "observation_id", "source", "logical_path", "line_number", "identity_status", "recognized_paths", "total_paths",
            "mapping_status", "attribute", "text_value", "number_value", "boolean_value", "unit", "raw_paths",
            "raw_value_json", "raw_also_mapped"), specification_preview_rows(outcomes))
        if destination.exists() or destination.is_symlink():
            raise FileExistsError("preview:destination_created_concurrently_no_overwrite")
        # POSIX rename cannot replace a nonempty directory; Windows refuses an
        # existing destination. Never use replace(), which could overwrite files.
        directory.rename(destination)
    return {"status": "PREVIEW_EXPORTED_NOT_PUBLISHED", "directory": str(destination), "files": 5}


def run(args):
    for value, ceiling in ((args.max_lines, MAX_TOTAL_LINES), (args.max_total_lines, MAX_TOTAL_LINES),
                           (args.max_bytes, MAX_TOTAL_BYTES), (args.max_line_bytes, MAX_LINE_BYTES)):
        if not 1 <= value <= ceiling:
            raise ValueError("input:resource_limit_out_of_range")
    descriptors = select_inputs(args)
    outcomes = prepare_batches(descriptors, args)
    plan, current = publication_plan(outcomes, descriptors, [])
    report = quality_report(outcomes, descriptors, current)
    report.update(quality_gates=evaluate_quality_gates(outcomes), logical_tables=list(logical_views()),
                  publication_prerequisites={"physical_store": STORE, "single_writer_sentinel": LOCAL_LOCK,
                                             "existing_views_required": True, "automatic_schema_migration": False},
                  history_scope="SELECTED_INPUTS_PREVIEW; write mode reconciles bounded persisted history")
    report["remaining_publication_blockers"] = [
        "HadoopCatalog_1.10_has_no_durable_ViewCatalog_for_the_proposed_five_logical_projections",
        "v3_store_schema_properties_and_shared_lock_sentinel_require_separate_provisioning",
    ]
    if not VERIFIED_IDENTITY_POLICIES:
        report["current_identity_blocker"] = "reviewed_supplier_identifier_uniqueness_stability_and_variant_evidence_missing"
    print(stable_json(report))
    if args.export_preview:
        print(stable_json(export_preview(outcomes, plan, report)))
    for o in outcomes:
        if o["status"] != "retained":
            print(stable_json({"kind": "rejected_evidence", **{k: o[k] for k in (
                "observation_id", "logical_path", "line_number", "status", "issues", "raw_line_base64")}}))
    spark = SparkSession.builder.appName("Silver-Pilot-Local").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        # Current projection is verified-only; observation history includes every
        # valid line, even duplicates, conflicts, unknown identity and bad times.
        rows = [tuple(o["product"][k] for k in FIELDS) for o in current.values()]
        frame = spark.createDataFrame(rows, SCHEMA)
        if frame.columns != FIELDS:
            raise RuntimeError("canonical:22_field_contract_mismatch")
        if args.write_iceberg:
            print(stable_json(merge_outcomes(spark, outcomes, descriptors)))
        else:
            print(stable_json({"status": "DRY_RUN_PREPARED_NOT_RUNTIME_VERIFIED", "verified_current_rows": len(rows),
                               "history_observations": sum(o["status"] == "retained" for o in outcomes),
                               "prepared_store_records": len(plan), "iceberg_writes": False}))
    finally:
        spark.stop()


def argument_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, nargs="+", action="append", help="Explicit local files; option may repeat")
    parser.add_argument("--input-metadata", help="Inline JSON provenance array; see select_inputs docstring")
    parser.add_argument("--max-lines", type=int, default=500, help="Physical lines per file")
    parser.add_argument("--max-total-lines", type=int, default=MAX_TOTAL_LINES)
    parser.add_argument("--max-bytes", type=int, default=MAX_TOTAL_BYTES)
    parser.add_argument("--max-line-bytes", type=int, default=MAX_LINE_BYTES)
    parser.add_argument("--write-iceberg", action="store_true", help="Require existing local store/views and shared publisher lock")
    parser.add_argument("--export-preview", action="store_true",
                        help="Export five inspection files to /opt/silver/reports/silver_preview; refuse existing output")
    return parser


if __name__ == "__main__":
    try:
        run(argument_parser().parse_args())
    except Exception as exc:
        # An unknown commit result is not success; retry must read the locked
        # authoritative store. No compensating delete or automatic lock cleanup.
        print(stable_json({"status": "BATCH_ABORTED_NO_SUCCESS_CLAIM", "error_type": type(exc).__name__,
                           "reason": str(exc), "recovery": "locked_store_reconciliation_required_for_write_attempts"}))
        raise SystemExit(1) from exc
