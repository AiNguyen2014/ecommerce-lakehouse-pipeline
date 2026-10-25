"""Bounded local Silver preparation; default is a read-only dry run.

Only explicitly selected files are read. Python handles bounded validation and
candidate history; Spark materializes the explicit 22-field contract. No source
specific rating scale, variant resolution, or production publication is implied.
The available design packet is PROPOSED: current-state publication is gated until
D1/D6 identity and history rules are supplied. No existing table is overwritten.
"""
import argparse
import base64
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re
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

VERSION = "silver-pilot-v2-evidence-1"
OUTCOME_TABLE = "silver_local.silver_test.observation_outcomes_v2"
# These are unresolved in the available design packet, not runtime overrides.
PUBLICATION_BLOCKERS = (
    "approved_D1_listing_identity_and_variant_rules_unavailable",
    "approved_D6_history_publication_and_single_writer_protocol_unavailable",
)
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


def build_candidate_history(outcomes):
    """Candidate analysis only; no authoritative product merge without D1.

    Require exact native (item_id, sku, product_url), scoped to supplier and
    marketplace. Disagreement blocks the candidate group. Exact raw-record
    duplicates leave the canonical preview but remain physical observations.
    """
    evidence = defaultdict(set)
    first_exact = {}
    for o in outcomes:
        if o["status"] != "retained":
            continue
        raw = o["raw"]
        exact_key = (o["source"], o["source_category"], o["ingest_date"], o["batch_id"], digest(raw))
        if exact_key in first_exact:
            o["duplicate_of"] = first_exact[exact_key]
        else:
            first_exact[exact_key] = o["observation_id"]
        native = [raw[k] for k in ("item_id", "sku", "product_url")]
        product = o["product"]
        if not any(product[k] is not None for k in ("item_id", "sku", "product_url")) or "product_url:invalid" in o["issues"]:
            continue
        candidate = digest(["listing-candidate-v1", raw["source"], raw["marketplace"], native])
        o["candidate_key"] = candidate
        for key, value in zip(("item_id", "sku", "product_url"), native):
            if value is not None and value != "":
                evidence[(raw["source"], raw["marketplace"], key, stable_json(value))].add(candidate)
    conflicts = set().union(*(keys for keys in evidence.values() if len(keys) > 1)) if evidence else set()
    current = {}
    groups = defaultdict(list)
    for o in outcomes:
        key = o["candidate_key"]
        if key in conflicts:
            o["issues"].append("identity:conflicting_evidence")
            o["event"] = "identity_conflict"
        elif key is not None and o["duplicate_of"] is None:
            groups[key].append(o)
    for key, observations in groups.items():
        by_batch = defaultdict(list)
        for o in observations:
            by_batch[(o["ingest_date"], o["batch_id"])].append(o)
        previous = None
        ambiguous = False
        for batch_key in sorted(by_batch):
            rows = by_batch[batch_key]
            # Don't invent last-writer-wins ordering inside one batch.
            if len(rows) > 1 or ambiguous:
                for o in rows:
                    o["issues"].append("identity:multiple_observations_in_batch")
                    o["event"] = "identity_conflict"
                current.pop(key, None)
                ambiguous = True
                continue
            o = rows[0]
            snapshot = {k: v for k, v in o["product"].items() if k != "crawler_at"}
            native_snapshot = {k: v for k, v in o["raw"].items() if k != "crawler_at"}
            o["state_hash"] = digest(["state-candidate-v1", snapshot, native_snapshot])
            if previous is None:
                o["event"] = "newly_observed_candidate"
                o["changed_fields"] = []
            else:
                o["previous_observation_id"] = previous["observation_id"]
                o["changed_fields"] = [k for k in FIELDS if k != "crawler_at" and
                                       digest(o["raw"][k]) != digest(previous["raw"][k])]
                o["event"] = "repeated_observation" if o["state_hash"] == previous["state_hash"] else "changed_candidate"
            current[key] = o["observation_id"]
            previous = o
    for o in outcomes:
        o["issues"] = sorted(set(o["issues"]))
    return current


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
                "repeated_observations_across_batches": sum(o["event"] == "repeated_observation" for o in rows),
                "identity_conflict_records": sum(o["event"] == "identity_conflict" for o in rows),
                "newly_observed_candidates": sum(o["event"] == "newly_observed_candidate" for o in rows),
                "changed_candidate_records": sum(o["event"] == "changed_candidate" for o in rows),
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
            "publication_blockers": list(PUBLICATION_BLOCKERS),
            "review_examples": [{k: o[k] for k in ("observation_id", "logical_path", "line_number", "issues")}
                                for o in outcomes if o["issues"]][:20],
            "summary": summarize(outcomes), "current_listing_candidates": len(current),
            "batches": [{"logical_path": b["logical_path"], "sha256": b["sha256"],
                         "ingest_date": b["ingest_date"], "batch_id": b["batch_id"],
                         **summarize(grouped[(b["logical_path"], b["sha256"])])} for b in descriptors]}


OUTCOME_SCHEMA = T.StructType([
    T.StructField("observation_id", T.StringType(), False),
    T.StructField("input_batch_key", T.StringType(), False),
    T.StructField("input_descriptor_hash", T.StringType(), False),
    T.StructField("transformation_version", T.StringType(), False),
    T.StructField("content_hash", T.StringType(), False),
    T.StructField("terminal_outcome", T.StringType(), False),
    T.StructField("evidence_json", T.StringType(), False),
    T.StructField("product", SCHEMA),
])


def merge_outcomes(spark, outcomes):
    """Prepared insert-only local history writer, gated on unresolved D1/D6.

    One table preserves quarantines and physical duplicates in the same commit.
    An approved protocol must supply single-writer exclusion and partial-batch
    retry semantics before enabling this function; there is no CLI gate bypass.
    Existing products_pilot is never changed. Schema creation is a separate task.
    """
    if PUBLICATION_BLOCKERS:
        raise RuntimeError("publication_blocked:" + ",".join(PUBLICATION_BLOCKERS))
    if spark.conf.get("spark.sql.catalog.silver_local.type", "") != "hadoop":
        raise ValueError("catalog:local_hadoop_required")
    if spark.conf.get("spark.sql.catalog.silver_local.warehouse", "").rstrip("/") not in (
            "/lakehouse/warehouse", "file:/lakehouse/warehouse", "file:///lakehouse/warehouse"):
        raise ValueError("catalog:approved_local_warehouse_required")
    if not spark.catalog.tableExists(OUTCOME_TABLE):
        raise RuntimeError("migration_required:create_version_pinned_outcome_table")
    target = spark.table(OUTCOME_TABLE)
    if target.schema != OUTCOME_SCHEMA:
        raise RuntimeError("migration_required:outcome_schema_mismatch")
    properties = {row["key"]: row["value"] for row in spark.sql("SHOW TBLPROPERTIES " + OUTCOME_TABLE).take(100)}
    if properties.get("silver.transformation_version") != VERSION or properties.get("format-version") != "2":
        raise RuntimeError("migration_required:version_pinned_iceberg_v2_required")
    staged = []
    for o in outcomes:
        # Cross-input-set comparisons belong to reports, not immutable evidence:
        # rerunning a subset must not change the stored observation payload.
        evidence = {k: o[k] for k in ("identity_tuple", "raw_line_sha256", "raw_line_base64", "normalization_issues")}
        payload = stable_json(evidence)
        fingerprint = digest([VERSION, o["status"], payload, o["product"]])
        batch_key = digest([o["source"], o["source_category"], o["ingest_date"], o["batch_id"]])
        descriptor_hash = digest([o["logical_path"], o["input_sha256"]])
        staged.append((o["observation_id"], batch_key, descriptor_hash, VERSION, fingerprint, o["status"], payload,
                       tuple(o["product"][k] for k in FIELDS) if o["product"] else None))
    frame = spark.createDataFrame(staged, OUTCOME_SCHEMA)
    frame.createOrReplaceTempView("silver_pilot_staged_outcomes")
    try:
        changed_batches = spark.sql(
            "SELECT s.input_batch_key FROM silver_pilot_staged_outcomes s JOIN " + OUTCOME_TABLE +
            " t ON s.input_batch_key = t.input_batch_key WHERE "
            "s.input_descriptor_hash <> t.input_descriptor_hash LIMIT 1").take(1)
        if changed_batches:
            raise RuntimeError("history:previous_batch_content_or_path_changed")
        conflicts = spark.sql("SELECT s.observation_id FROM silver_pilot_staged_outcomes s JOIN " + OUTCOME_TABLE +
                              " t ON s.observation_id = t.observation_id WHERE s.content_hash <> t.content_hash"
                              " OR s.transformation_version <> t.transformation_version LIMIT 1").take(1)
        if conflicts:
            raise RuntimeError("history:existing_observation_content_conflict")
        spark.sql("MERGE INTO " + OUTCOME_TABLE + " t USING silver_pilot_staged_outcomes s "
                  "ON t.observation_id = s.observation_id WHEN NOT MATCHED THEN INSERT *")
    finally:
        spark.catalog.dropTempView("silver_pilot_staged_outcomes")


def run(args):
    # CLI cannot raise the hard ceilings on this constrained development host.
    for value, ceiling in ((args.max_lines, MAX_TOTAL_LINES), (args.max_total_lines, MAX_TOTAL_LINES),
                           (args.max_bytes, MAX_TOTAL_BYTES), (args.max_line_bytes, MAX_LINE_BYTES)):
        if not 1 <= value <= ceiling:
            raise ValueError("input:resource_limit_out_of_range")
    if args.write_iceberg and PUBLICATION_BLOCKERS:
        raise RuntimeError("publication_blocked:" + ",".join(PUBLICATION_BLOCKERS))
    descriptors = select_inputs(args)
    outcomes = prepare_batches(descriptors, args)
    current = build_candidate_history(outcomes)
    print(stable_json(quality_report(outcomes, descriptors, current)))
    # All unsuccessful terminal outcomes retain reversible bytes on stdout.
    # No report files are created; output is bounded by the hard input caps.
    for o in outcomes:
        if o["status"] != "retained":
            print(stable_json({"kind": "rejected_evidence", **{k: o[k] for k in (
                "observation_id", "logical_path", "line_number", "status", "issues", "raw_line_base64")}}))
    spark = SparkSession.builder.appName("Silver-Pilot-Local").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        rows = [tuple(o["product"][k] for k in FIELDS) for o in outcomes
                if o["status"] == "retained" and o["duplicate_of"] is None]
        frame = spark.createDataFrame(rows, SCHEMA)
        if frame.columns != FIELDS:
            raise RuntimeError("canonical:22_field_contract_mismatch")
        if args.write_iceberg:
            merge_outcomes(spark, outcomes)
        else:
            # No count()/collect()/write action is needed for this preparation.
            print(stable_json({"status": "DRY_RUN_PREPARED_NOT_RUNTIME_VERIFIED", "canonical_candidate_rows": len(rows),
                               "publication_enabled": False}))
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
    parser.add_argument("--write-iceberg", action="store_true", help="Write intent; unresolved design gate still applies")
    return parser


if __name__ == "__main__":
    run(argument_parser().parse_args())
