
"""Gold -> PostgreSQL serving-store incremental upsert.

Gold remains the source of truth.
PostgreSQL is an incremental serving/read model.

Guarantees:
- Normal sync uses upserts only; it never truncates or implicitly deletes.
- Offer IDs preserve Gold's listing observation key.
- Source-specific, fail-closed specification parsing.
- Products are written before offers and attributes (FK-safe).
- All upserts and the sync audit row share one transaction.
- Re-running the same export is idempotent for the same keys.
- Missing records in later exports are NOT implicitly deleted.
- Schema application is opt-in, never automatic.
"""

from __future__ import annotations

import json
import atexit
import hashlib
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any


_SCHEMA: str | None = None

_REQUIRED = (
    "dim_product",
    "product_listing",
    "fact_product_listing",
    "fact_product_specification",
    "dim_retailer",
)

_ALLOWED_ATTRIBUTE_STATUSES = {
    "ok",
    "ambiguous",
    "missing",
    "unparseable",
}


# ---------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------

def _schema_sql() -> str:
    global _SCHEMA

    if _SCHEMA is None:
        schema_path = Path(__file__).parent / "pg_schema.sql"

        if not schema_path.is_file():
            raise FileNotFoundError(
                f"PostgreSQL schema file not found: {schema_path}"
            )

        _SCHEMA = schema_path.read_text(encoding="utf-8")

    return _SCHEMA


# ---------------------------------------------------------------------
# Basic validation / normalization
# ---------------------------------------------------------------------

def _require_key(
    row: dict,
    key: str,
    context: str,
) -> str:
    value = row.get(key)

    if value is None:
        raise ValueError(f"Missing {key} in {context}")

    value = str(value).strip()

    if not value:
        raise ValueError(f"Empty {key} in {context}")

    return value


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None

    value = str(value).strip()

    return value if value else None


def _to_bool(
    value: Any,
    default: bool | None = None,
    context: str = "boolean value",
) -> bool:
    if value is None:
        if default is not None:
            return default

        raise ValueError(f"Missing {context}")

    if isinstance(value, bool):
        return value

    if isinstance(value, int) and value in (0, 1):
        return bool(value)

    if isinstance(value, str):
        normalized = value.strip().lower()

        if normalized in {"true", "1", "yes", "y"}:
            return True

        if normalized in {"false", "0", "no", "n"}:
            return False

    raise ValueError(
        f"Invalid boolean value for {context}: {value!r}"
    )


def _to_int_optional(
    value: Any,
    context: str,
) -> int | None:
    if value is None or value == "":
        return None

    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError(
            f"Invalid integer value for {context}: {value!r}"
        )

    if not number.is_finite():
        raise ValueError(
            f"Non-finite integer value for {context}: {value!r}"
        )

    if number != number.to_integral_value():
        raise ValueError(
            f"Non-integer value for {context}: {value!r}"
        )

    return int(number)


def _to_int_price(raw: Any) -> int | None:
    """Convert Gold price to integer VND without float rounding."""

    if raw is None or raw == "":
        return None

    try:
        value = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None

    if not value.is_finite() or value <= 0:
        return None

    # VND serving price is stored as bigint.
    # Reject fractional VND rather than silently rounding it.
    if value != value.to_integral_value():
        return None

    return int(value)


def _normalize_snapshot_id(
    value: Any,
    field_name: str,
) -> int | None:
    if value is None or value == "":
        return None

    result = _to_int_optional(value, field_name)

    if result is not None and result < 0:
        raise ValueError(
            f"{field_name} must not be negative: {result}"
        )

    return result


def _normalize_gold_snapshot_id(value: Any) -> str | None:
    return _optional_text(value)


def _parse_observed_at(value: Any) -> datetime | None:
    """Parse an ISO timestamp; naive timestamps are documented as UTC."""

    if value is None or value == "":
        return None

    if isinstance(value, datetime):
        result = value
    else:
        raw = str(value).strip()

        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"

        try:
            result = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(
                f"Invalid observed_at timestamp: {value!r}"
            ) from exc

    if result.tzinfo is None or result.utcoffset() is None:
        result = result.replace(tzinfo=timezone.utc)

    return result


def _json_text(value: Any) -> str | None:
    if value is None:
        return None

    if isinstance(value, str):
        return value

    return json.dumps(
        value,
        ensure_ascii=False,
        default=str,
    )


# ---------------------------------------------------------------------
# Gold export loading
# ---------------------------------------------------------------------

def load_sample(path: str | Path) -> dict:
    """Validate export metadata while leaving large dataset arrays streamed."""

    path = Path(path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Gold export not found: {path}"
        )

    try:
        import ijson

        meta = {}
        dataset_names = set()
        dataset_arrays = set()
        root_seen = False
        datasets_seen = False
        with path.open("rb") as handle:
            for prefix, event, value in ijson.parse(
                handle,
                use_float=True,
            ):
                if prefix == "" and event == "start_map":
                    root_seen = True
                elif prefix == "datasets" and event == "start_map":
                    datasets_seen = True
                elif prefix == "datasets" and event == "map_key":
                    dataset_names.add(value)
                elif (
                    prefix.startswith("datasets.")
                    and event == "start_array"
                    and prefix.count(".") == 1
                ):
                    dataset_arrays.add(prefix.partition(".")[2])
                elif prefix in {
                    "export_type",
                    "source_gold_table",
                    "source_snapshot_id",
                    "generated_from",
                    "note",
                    "gold_policy_hash",
                    "source_policy_hash",
                    "gold_snapshot_id",
                } and event in {"string", "number", "boolean", "null"}:
                    meta[prefix] = value
    except Exception as exc:
        raise ValueError(
            f"Invalid Gold JSON export: {path}"
        ) from exc

    if not root_seen:
        raise ValueError(
            "Gold export root must be a JSON object"
        )
    if not datasets_seen:
        raise ValueError(
            "Gold export has no valid datasets object"
        )

    missing = [
        name for name in _REQUIRED
        if name not in dataset_names
    ]

    if missing:
        raise ValueError(
            f"Gold export missing datasets: {missing}"
        )
    invalid = [
        name for name in _REQUIRED
        if name not in dataset_arrays
    ]
    if invalid:
        raise ValueError(
            f"Gold datasets must be arrays: {invalid}"
        )

    meta["gold_snapshot_id"] = (
        _normalize_gold_snapshot_id(
            meta.get("gold_snapshot_id")
        )
    )

    meta["source_snapshot_id"] = (
        _normalize_snapshot_id(
            meta.get("source_snapshot_id"),
            "source_snapshot_id",
        )
    )

    return {
        "meta": meta,
        "datasets": {name: [] for name in dataset_names},
        "dataset_path": path,
    }


def _iter_dataset_rows(sample: dict, dataset_name: str):
    dataset_path = sample.get("dataset_path")
    if dataset_path is None:
        yield from sample["datasets"][dataset_name]
        return

    import ijson

    with Path(dataset_path).open("rb") as handle:
        for index, row in enumerate(
            ijson.items(
                handle,
                f"datasets.{dataset_name}.item",
                use_float=True,
            )
        ):
            if not isinstance(row, dict):
                raise ValueError(
                    f"{dataset_name}[{index}] must be a JSON object"
                )
            yield row


def _build_duplicate_offer_cleanup_targets(
    sample: dict,
    expected_count: int,
) -> list[dict[str, str]]:
    if (
        isinstance(expected_count, bool)
        or not isinstance(expected_count, int)
        or expected_count <= 0
    ):
        raise ValueError("expected_count must be a positive integer")

    targets = {}
    observation_keys = set()

    for index, row in enumerate(
        _iter_dataset_rows(sample, "fact_product_listing")
    ):
        context = f"fact_product_listing[{index}]"
        if not _to_bool(
            row.get("is_current"),
            default=False,
            context=f"{context}.is_current",
        ):
            continue

        listing_key = _require_key(row, "listing_key", context)
        observation_key = _require_key(
            row,
            "listing_observation_key",
            context,
        )
        if observation_key == f"{listing_key}:current":
            raise ValueError(
                f"Gold observation key collides with cleanup target "
                f"for listing_key={listing_key}"
            )
        if listing_key in targets:
            raise ValueError(
                f"Multiple current rows for listing_key={listing_key}"
            )
        if observation_key in observation_keys:
            raise ValueError(
                f"Duplicate listing_observation_key={observation_key}"
            )

        targets[listing_key] = observation_key
        observation_keys.add(observation_key)

    if len(targets) != expected_count:
        raise ValueError(
            "Current Gold listing count does not match approved cleanup "
            f"count: expected={expected_count}, actual={len(targets)}"
        )

    return [
        {
            "listing_key": listing_key,
            "observation_key": targets[listing_key],
        }
        for listing_key in sorted(targets)
    ]


def _iter_specification_groups(sample: dict, product_keys: set[str]):
    fd, db_path = tempfile.mkstemp(
        prefix="gold-sync-specs-",
        suffix=".sqlite",
    )
    os.close(fd)
    connection = sqlite3.connect(db_path)

    def cleanup():
        connection.close()
        Path(db_path).unlink(missing_ok=True)

    atexit.register(cleanup)
    try:
        connection.execute("PRAGMA journal_mode=OFF")
        connection.execute("PRAGMA synchronous=OFF")
        connection.execute("PRAGMA temp_store=FILE")
        connection.execute("PRAGMA cache_size=-8192")
        connection.execute(
            "CREATE TABLE specifications ("
            "product_key TEXT NOT NULL, "
            "row_order INTEGER NOT NULL, "
            "row_json TEXT NOT NULL)"
        )

        for index, row in enumerate(
            _iter_dataset_rows(sample, "fact_product_specification")
        ):
            context = f"fact_product_specification[{index}]"
            product_key = _require_key(row, "product_key", context)
            if product_key not in product_keys:
                raise ValueError(
                    "Specification references unknown product_key: "
                    f"{product_key}"
                )
            connection.execute(
                "INSERT INTO specifications "
                "(product_key, row_order, row_json) VALUES (?, ?, ?)",
                (
                    product_key,
                    index,
                    json.dumps(row, ensure_ascii=False, separators=(",", ":")),
                ),
            )

        connection.execute(
            "CREATE INDEX specifications_product_order "
            "ON specifications(product_key, row_order)"
        )
        connection.commit()

        product_cursor = connection.execute(
            "SELECT DISTINCT product_key FROM specifications "
            "ORDER BY product_key"
        )
        for (product_key,) in product_cursor:
            rows = connection.execute(
                "SELECT row_json FROM specifications "
                "WHERE product_key = ? ORDER BY row_order",
                (product_key,),
            )
            yield product_key, [json.loads(row[0]) for row in rows]
    finally:
        atexit.unregister(cleanup)
        cleanup()


# ---------------------------------------------------------------------
# Retailer / listing maps
# ---------------------------------------------------------------------

def _retailer_maps(dim_retailer: list[dict]):
    names: dict[str, str | None] = {}
    sources: dict[str, str] = {}

    for row in dim_retailer:
        retailer_key = _require_key(
            row,
            "retailer_key",
            "dim_retailer",
        )

        if retailer_key in names:
            raise ValueError(
                f"Duplicate retailer_key: {retailer_key}"
            )

        names[retailer_key] = _optional_text(
            row.get("retailer_name")
        )

        sources[retailer_key] = _require_key(
            row,
            "source",
            f"dim_retailer[{retailer_key}]",
        )

    return names, sources


def _load_listing_maps(product_listing: list[dict]):
    listing_by_key: dict[str, dict] = {}
    listing_by_product: dict[str, list[str]] = {}

    for index, row in enumerate(product_listing):
        context = f"product_listing[{index}]"

        listing_key = _require_key(
            row,
            "listing_key",
            context,
        )

        product_key = _require_key(
            row,
            "product_key",
            context,
        )

        if listing_key in listing_by_key:
            raise ValueError(
                f"Duplicate listing_key: {listing_key}"
            )

        listing_by_key[listing_key] = row

        listing_by_product.setdefault(
            product_key,
            [],
        ).append(listing_key)

    # Deterministic ordering for canonical listing selection.
    for product_key in listing_by_product:
        listing_by_product[product_key].sort()

    return listing_by_key, listing_by_product


# ---------------------------------------------------------------------
# Build serving-store rows
# ---------------------------------------------------------------------

def build_load(
    sample: dict,
    registry_path: str | Path | None = None,
) -> dict:
    """Convert Gold datasets into validated PostgreSQL rows."""

    from .parser import GoldSpecParser

    if not isinstance(sample, dict):
        raise TypeError("sample must be a dictionary")

    datasets = sample.get("datasets")
    meta = sample.get("meta")

    if not isinstance(datasets, dict):
        raise ValueError("sample.datasets must be a dictionary")

    if not isinstance(meta, dict):
        raise ValueError("sample.meta must be a dictionary")

    missing = [
        name for name in _REQUIRED
        if name not in datasets
    ]

    if missing:
        raise ValueError(
            f"Gold sample missing datasets: {missing}"
        )

    for name in _REQUIRED:
        if not isinstance(datasets[name], list):
            raise ValueError(
                f"Gold dataset {name} must be a list"
            )

    parser = GoldSpecParser(registry_path)
    registry_version = _optional_text(
        parser.registry_version
    )

    if not registry_version:
        raise ValueError(
            "Parser registry_version is missing"
        )

    retailer_names, retailer_sources = _retailer_maps(
        list(_iter_dataset_rows(sample, "dim_retailer"))
    )

    listing_by_key, listing_by_product = (
        _load_listing_maps(
            list(_iter_dataset_rows(sample, "product_listing"))
        )
    )

    def source_of_listing(listing_key: str) -> str:
        listing = listing_by_key.get(listing_key)

        if listing is None:
            raise ValueError(
                f"Unknown listing_key: {listing_key}"
            )

        retailer_key = _require_key(
            listing,
            "retailer_key",
            f"product_listing[{listing_key}]",
        )

        source = retailer_sources.get(retailer_key)

        if not source:
            raise ValueError(
                "Cannot resolve source for listing "
                f"{listing_key}, retailer_key={retailer_key}"
            )

        return source

    # -------------------------------------------------------------
    # Products
    # -------------------------------------------------------------

    products: list[dict] = []
    seen_product_keys: set[str] = set()
    product_source: dict[str, str] = {}

    for index, row in enumerate(
        _iter_dataset_rows(sample, "dim_product")
    ):
        context = f"dim_product[{index}]"

        product_key = _require_key(
            row,
            "product_key",
            context,
        )

        if product_key in seen_product_keys:
            raise ValueError(
                f"Duplicate product_key: {product_key}"
            )

        seen_product_keys.add(product_key)

        # Support either listing_id or listing_key in dim_product.
        explicit_listing = (
            row.get("listing_key")
            or row.get("listing_id")
        )

        if explicit_listing is not None:
            listing_key = str(explicit_listing).strip()

            if listing_key not in listing_by_key:
                raise ValueError(
                    f"{context} references unknown listing: "
                    f"{listing_key}"
                )

        else:
            candidates = listing_by_product.get(
                product_key,
                [],
            )

            if not candidates:
                raise ValueError(
                    f"No listing found for product_key: "
                    f"{product_key}"
                )

            # A deterministic canonical listing is needed because
            # catalog_product has one NOT NULL listing_key/source.
            listing_key = candidates[0]

        listing = listing_by_key[listing_key]

        listing_product_key = _require_key(
            listing,
            "product_key",
            f"product_listing[{listing_key}]",
        )

        if listing_product_key != product_key:
            raise ValueError(
                f"Product/listing mismatch: product_key={product_key}, "
                f"listing_key={listing_key}, "
                f"listing.product_key={listing_product_key}"
            )

        source = source_of_listing(listing_key)

        # If a product has multiple listings, this schema can only
        # store one source on catalog_product. Do not silently select
        # across different sources.
        all_listing_keys = listing_by_product.get(
            product_key,
            [],
        )

        all_sources = {
            source_of_listing(key)
            for key in all_listing_keys
        }

        if len(all_sources) > 1:
            raise ValueError(
                "A product_key maps to multiple sources, but "
                "catalog_product stores only one source: "
                f"{product_key} -> {sorted(all_sources)}"
            )

        product_source[product_key] = source

        name = _optional_text(
            row.get("product_name")
            or row.get("name")
        )

        if not name:
            name = product_key

        category_code = _optional_text(
            row.get("category_code")
        ) or "unknown"

        products.append({
            "product_key": product_key,
            "listing_key": listing_key,
            "source": source,
            "category_code": category_code,
            "brand": _optional_text(row.get("brand")),
            "name": name,
            "description": _optional_text(
                row.get("description")
            ),
            "image_url": _optional_text(
                row.get("image_url")
            ),
            "product_url": _optional_text(
                row.get("product_url")
            ),
            "is_active": _to_bool(
                row.get("is_active"),
                default=True,
                context=f"{context}.is_active",
            ),
            "gold_snapshot_id": meta.get(
                "gold_snapshot_id"
            ),
            "source_snapshot_id": meta.get(
                "source_snapshot_id"
            ),
            "observed_at": None,
            "registry_version": registry_version,
        })

    product_keys = {
        row["product_key"]
        for row in products
    }

    # -------------------------------------------------------------
    # Offers
    # -------------------------------------------------------------

    offers: list[dict] = []
    seen_offer_ids: set[str] = set()
    seen_current_listings: set[str] = set()

    for index, row in enumerate(
        _iter_dataset_rows(sample, "fact_product_listing")
    ):
        context = f"fact_product_listing[{index}]"

        is_current = _to_bool(
            row.get("is_current"),
            default=False,
            context=f"{context}.is_current",
        )

        if not is_current:
            continue

        product_key = _require_key(
            row,
            "product_key",
            context,
        )

        if product_key not in product_keys:
            raise ValueError(
                f"Offer references unknown product_key: "
                f"{product_key}"
            )

        listing_key = _require_key(
            row,
            "listing_key",
            context,
        )

        listing = listing_by_key.get(listing_key)

        if listing is None:
            raise ValueError(
                f"Offer references unknown listing_key: "
                f"{listing_key}"
            )

        listing_product_key = _require_key(
            listing,
            "product_key",
            f"product_listing[{listing_key}]",
        )

        if listing_product_key != product_key:
            raise ValueError(
                "Offer product/listing mismatch: "
                f"product_key={product_key}, "
                f"listing_key={listing_key}, "
                f"listing.product_key={listing_product_key}"
            )

        retailer_key = _require_key(
            listing,
            "retailer_key",
            f"product_listing[{listing_key}]",
        )

        retailer_name = retailer_names.get(retailer_key)

        price_vnd = _to_int_price(
            row.get("price")
        )

        price_ok = (
            row.get("price_status") == "OK"
            and price_vnd is not None
            and price_vnd > 0
        )

        stock_quantity = _to_int_optional(
            row.get("stock_quantity"),
            f"{context}.stock_quantity",
        )

        # Unknown inventory is not equivalent to out-of-stock.
        if stock_quantity is None:
            availability_status = "UNKNOWN"
        elif stock_quantity <= 0:
            availability_status = "OUT_OF_STOCK"
        else:
            availability_status = "IN_STOCK"

        eligible = (
            price_ok
            and availability_status == "IN_STOCK"
        )

        # Preserve Gold's observation key so this upsert matches existing rows.
        offer_id = (
            _optional_text(row.get("listing_observation_key"))
            or f"{listing_key}:current"
        )

        if offer_id in seen_offer_ids:
            raise ValueError(
                f"Duplicate current offer ID: {offer_id}"
            )

        if listing_key in seen_current_listings:
            raise ValueError(
                f"Multiple current rows for listing_key: "
                f"{listing_key}"
            )

        seen_offer_ids.add(offer_id)
        seen_current_listings.add(listing_key)

        observed_at = _parse_observed_at(
            row.get("observed_at")
        )

        offers.append({
            "offer_id": offer_id,
            "product_key": product_key,
            "listing_key": listing_key,
            "retailer": retailer_name,
            "currency": (
                _optional_text(row.get("currency"))
                or "VND"
            ),
            "price_vnd": price_vnd,
            "price_status": _optional_text(
                row.get("price_status")
            ),
            "stock_quantity": stock_quantity,
            "stock_status": _optional_text(
                row.get("stock_status")
            ),
            "condition": _optional_text(
                row.get("condition")
            ),
            "availability_status": availability_status,
            "eligible": eligible,
            "observed_at": observed_at,
        })

    # -------------------------------------------------------------
    # Product observed_at from current offers
    # -------------------------------------------------------------

    max_observed_at: dict[str, datetime] = {}

    for offer in offers:
        observed_at = offer["observed_at"]

        if observed_at is None:
            continue

        product_key = offer["product_key"]
        current = max_observed_at.get(product_key)

        if current is None or observed_at > current:
            max_observed_at[product_key] = observed_at

    for product in products:
        product["observed_at"] = max_observed_at.get(
            product["product_key"]
        )

    # -------------------------------------------------------------
    # Specifications
    # -------------------------------------------------------------

    attributes: list[dict] = []

    parse_report = {
        "ok": 0,
        "ambiguous": 0,
        "missing": 0,
        "unparseable": 0,
        "ambiguous_by_attribute": {},
        "attributes_parsed": 0,
        "products_without_source": 0,
        "products_with_specs": 0,
    }

    for product_key, spec_rows in _iter_specification_groups(
        sample,
        product_keys,
    ):
        parse_report["products_with_specs"] += 1
        source = product_source.get(product_key)

        if not source:
            # Fail closed: never silently discard specifications.
            raise ValueError(
                "Cannot resolve source for specifications of "
                f"product_key={product_key}"
            )

        parsed = parser.parse_product(
            source,
            spec_rows,
        )

        if not isinstance(parsed, dict):
            raise ValueError(
                f"Parser returned invalid result for {product_key}"
            )

        records = parsed.get("records")

        if not isinstance(records, list):
            raise ValueError(
                f"Parser records must be a list for {product_key}"
            )

        for record_index, record in enumerate(records):
            context = (
                f"parser.records[{product_key}][{record_index}]"
            )

            if not isinstance(record, dict):
                raise ValueError(
                    f"Invalid parser record: {context}"
                )

            attribute_name = _require_key(
                record,
                "attribute",
                context,
            )

            status = _require_key(
                record,
                "value_status",
                context,
            )

            if status not in _ALLOWED_ATTRIBUTE_STATUSES:
                raise ValueError(
                    f"Unsupported value_status={status!r} "
                    f"in {context}"
                )

            parse_report[status] += 1

            if status == "ambiguous":
                counts = parse_report[
                    "ambiguous_by_attribute"
                ]

                counts[attribute_name] = (
                    counts.get(attribute_name, 0) + 1
                )

            value = record.get("value")

            value_num = None
            value_str = None

            if isinstance(value, bool):
                # bool is a subclass of int in Python.
                value_str = str(value)

            elif isinstance(value, (int, float, Decimal)):
                try:
                    numeric_value = Decimal(str(value))

                    if not numeric_value.is_finite():
                        raise ValueError(
                            f"Non-finite attribute value in {context}"
                        )

                    value_num = float(numeric_value)

                except (InvalidOperation, ValueError):
                    raise ValueError(
                        f"Invalid numeric attribute in {context}"
                    )

            elif value is not None:
                value_str = str(value)

            spec_names = record.get("spec_names") or []

            if not isinstance(spec_names, list):
                raise ValueError(
                    f"spec_names must be a list in {context}"
                )

            normalized_spec_names = []

            for spec_name in spec_names:
                if spec_name is None:
                    continue

                normalized_name = str(spec_name).strip()

                if normalized_name:
                    normalized_spec_names.append(
                        normalized_name
                    )

            attributes.append({
                "product_key": product_key,
                "source": source,
                "attribute": attribute_name,
                "value_num": value_num,
                "value_str": value_str,
                "value_status": status,
                "raw_value": _json_text(
                    record.get("raw_value")
                ),
                "spec_names": normalized_spec_names,
                "registry_version": registry_version,
            })

    # -------------------------------------------------------------
    # Validate target uniqueness before opening DB transaction
    # -------------------------------------------------------------

    attribute_keys = set()

    for row in attributes:
        key = (
            row["product_key"],
            row["source"],
            row["attribute"],
        )

        if key in attribute_keys:
            raise ValueError(
                f"Duplicate catalog_attribute key: {key}"
            )

        attribute_keys.add(key)

    parse_report["attributes_parsed"] = len(attributes)

    row_counts = {
        "catalog_product": len(products),
        "catalog_offer": len(offers),
        "catalog_attribute": len(attributes),
    }

    return {
        "meta": meta,
        "products": products,
        "offers": offers,
        "attributes": attributes,
        "parse_report": parse_report,
        "row_counts": row_counts,
        "registry_version": registry_version,
    }


# ---------------------------------------------------------------------
# PostgreSQL upserts
# ---------------------------------------------------------------------

def _insert_product(cur, row: dict):
    cur.execute(
        """
        INSERT INTO public.catalog_product (
            product_key,
            listing_key,
            source,
            category_code,
            brand,
            name,
            description,
            image_url,
            product_url,
            is_active,
            gold_snapshot_id,
            source_snapshot_id,
            observed_at,
            registry_version
        )
        VALUES (
            %(product_key)s,
            %(listing_key)s,
            %(source)s,
            %(category_code)s,
            %(brand)s,
            %(name)s,
            %(description)s,
            %(image_url)s,
            %(product_url)s,
            %(is_active)s,
            %(gold_snapshot_id)s,
            %(source_snapshot_id)s,
            %(observed_at)s,
            %(registry_version)s
        )
        ON CONFLICT (product_key) DO UPDATE SET
            listing_key = EXCLUDED.listing_key,
            source = EXCLUDED.source,
            category_code = EXCLUDED.category_code,
            brand = EXCLUDED.brand,
            name = EXCLUDED.name,
            description = EXCLUDED.description,
            image_url = EXCLUDED.image_url,
            product_url = EXCLUDED.product_url,
            is_active = EXCLUDED.is_active,
            gold_snapshot_id = EXCLUDED.gold_snapshot_id,
            source_snapshot_id = EXCLUDED.source_snapshot_id,
            observed_at = EXCLUDED.observed_at,
            registry_version = EXCLUDED.registry_version
        """,
        row,
    )


def _insert_offer(cur, row: dict):
    cur.execute(
        """
        INSERT INTO public.catalog_offer (
            offer_id,
            product_key,
            listing_key,
            retailer,
            currency,
            price_vnd,
            price_status,
            stock_quantity,
            stock_status,
            condition,
            availability_status,
            eligible,
            observed_at
        )
        VALUES (
            %(offer_id)s,
            %(product_key)s,
            %(listing_key)s,
            %(retailer)s,
            %(currency)s,
            %(price_vnd)s,
            %(price_status)s,
            %(stock_quantity)s,
            %(stock_status)s,
            %(condition)s,
            %(availability_status)s,
            %(eligible)s,
            %(observed_at)s
        )
        ON CONFLICT (offer_id) DO UPDATE SET
            product_key = EXCLUDED.product_key,
            listing_key = EXCLUDED.listing_key,
            retailer = EXCLUDED.retailer,
            currency = EXCLUDED.currency,
            price_vnd = EXCLUDED.price_vnd,
            price_status = EXCLUDED.price_status,
            stock_quantity = EXCLUDED.stock_quantity,
            stock_status = EXCLUDED.stock_status,
            condition = EXCLUDED.condition,
            availability_status = EXCLUDED.availability_status,
            eligible = EXCLUDED.eligible,
            observed_at = EXCLUDED.observed_at
        """,
        row,
    )


def _insert_attribute(cur, row: dict):
    cur.execute(
        """
        INSERT INTO public.catalog_attribute (
            product_key,
            source,
            attribute,
            value_num,
            value_str,
            value_status,
            raw_value,
            spec_names,
            registry_version
        )
        VALUES (
            %(product_key)s,
            %(source)s,
            %(attribute)s,
            %(value_num)s,
            %(value_str)s,
            %(value_status)s,
            %(raw_value)s,
            %(spec_names)s,
            %(registry_version)s
        )
        ON CONFLICT (product_key, source, attribute) DO UPDATE SET
            value_num = EXCLUDED.value_num,
            value_str = EXCLUDED.value_str,
            value_status = EXCLUDED.value_status,
            raw_value = EXCLUDED.raw_value,
            spec_names = EXCLUDED.spec_names,
            registry_version = EXCLUDED.registry_version
        """,
        row,
    )


# ---------------------------------------------------------------------
# Atomic write
# ---------------------------------------------------------------------

def write_to_pg(
    conn,
    load: dict,
    apply_schema: bool = False,
) -> dict:
    """Apply incremental upserts and audit row atomically."""

    if not hasattr(conn, "transaction"):
        raise TypeError(
            "Connection must support psycopg transaction()"
        )

    required_load_keys = (
        "meta",
        "products",
        "offers",
        "attributes",
        "parse_report",
        "row_counts",
        "registry_version",
    )

    missing = [
        key for key in required_load_keys
        if key not in load
    ]

    if missing:
        raise ValueError(
            f"Invalid load object; missing keys: {missing}"
        )

    run_id = None

    with conn.transaction():
        with conn.cursor() as cur:

            # Schema changes are explicitly opt-in.
            if apply_schema:
                cur.execute(_schema_sql())

            # FK-safe order.
            for row in load["products"]:
                _insert_product(cur, row)

            for row in load["offers"]:
                _insert_offer(cur, row)

            for row in load["attributes"]:
                _insert_attribute(cur, row)

            cur.execute(
                """
                INSERT INTO public.sync_run (
                    source_path,
                    gold_snapshot_id,
                    source_snapshot_id,
                    registry_version,
                    row_counts,
                    parse_report,
                    finished_at
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s::jsonb,
                    %s::jsonb,
                    now()
                )
                RETURNING run_id
                """,
                (
                    load["meta"].get("generated_from"),
                    load["meta"].get("gold_snapshot_id"),
                    load["meta"].get("source_snapshot_id"),
                    load["registry_version"],
                    json.dumps(
                        load["row_counts"],
                        ensure_ascii=False,
                    ),
                    json.dumps(
                        load["parse_report"],
                        ensure_ascii=False,
                    ),
                ),
            )

            result_row = cur.fetchone()

            if not result_row:
                raise RuntimeError(
                    "Failed to retrieve sync_run.run_id"
                )

            run_id = result_row[0]

    return {
        "run_id": run_id,
        "row_counts": load["row_counts"],
        "parse_report": load["parse_report"],
    }


def cleanup_duplicate_current_offers(
    dsn: str,
    sample_path: str | Path,
    expected_count: int,
) -> dict:
    """Delete only approved :current IDs with matching Gold offer identities."""

    import psycopg

    if not dsn:
        raise ValueError("PostgreSQL DSN is required")

    sample = load_sample(sample_path)
    targets = _build_duplicate_offer_cleanup_targets(
        sample,
        expected_count,
    )
    targets_json = json.dumps(
        targets,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    expected_ids = sorted(
        f"{target['listing_key']}:current"
        for target in targets
    )

    conn = psycopg.connect(
        dsn,
        autocommit=False,
        connect_timeout=30,
    )

    try:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT count(*)
                    FROM public.catalog_offer
                    WHERE offer_id LIKE %s
                    """,
                    ("%:current",),
                )
                current_id_count = cur.fetchone()[0]
                if current_id_count != expected_count:
                    raise ValueError(
                        "Unexpected number of :current offer IDs: "
                        f"expected={expected_count}, "
                        f"actual={current_id_count}"
                    )

                cur.execute(
                    """
                    SELECT count(*)
                    FROM jsonb_to_recordset(%s::jsonb)
                         AS target(listing_key text, observation_key text)
                    JOIN public.catalog_offer AS duplicate
                      ON duplicate.offer_id =
                         target.listing_key || ':current'
                     AND duplicate.listing_key = target.listing_key
                    JOIN public.catalog_offer AS gold
                      ON gold.offer_id = target.observation_key
                     AND gold.listing_key = target.listing_key
                    """,
                    (targets_json,),
                )
                matched_count = cur.fetchone()[0]
                if matched_count != expected_count:
                    raise ValueError(
                        "Duplicate offers do not all have matching Gold "
                        "observation rows: "
                        f"expected={expected_count}, actual={matched_count}"
                    )

                cur.execute(
                    """
                    DELETE FROM public.catalog_offer AS duplicate
                    USING jsonb_to_recordset(%s::jsonb)
                          AS target(listing_key text, observation_key text)
                    WHERE duplicate.offer_id =
                          target.listing_key || ':current'
                      AND duplicate.listing_key = target.listing_key
                      AND EXISTS (
                          SELECT 1
                          FROM public.catalog_offer AS gold
                          WHERE gold.offer_id = target.observation_key
                            AND gold.listing_key = target.listing_key
                      )
                    RETURNING duplicate.offer_id
                    """,
                    (targets_json,),
                )
                deleted_ids = sorted(row[0] for row in cur.fetchall())
                if deleted_ids != expected_ids:
                    raise RuntimeError(
                        "Deleted offer IDs did not match the approved "
                        "target set; transaction will be rolled back."
                    )

        digest = hashlib.sha256(
            "\n".join(deleted_ids).encode("utf-8")
        ).hexdigest()
        return {
            "deleted_count": len(deleted_ids),
            "expected_count": expected_count,
            "deleted_offer_ids_sha256": digest,
        }
    finally:
        conn.close()


# ---------------------------------------------------------------------
# Run / CLI
# ---------------------------------------------------------------------

def run(
    dsn: str,
    sample_path: str | Path,
    print_report: bool = True,
    apply_schema: bool = False,
    registry_path: str | Path | None = None,
) -> dict:
    """Build and write a Gold export to PostgreSQL."""

    import psycopg

    if not dsn:
        raise ValueError("PostgreSQL DSN is required")

    # Build and validate everything before opening DB connection.
    sample = load_sample(sample_path)

    load = build_load(
        sample,
        registry_path=registry_path,
    )

    conn = psycopg.connect(
        dsn,
        autocommit=False,
        connect_timeout=30,
    )

    try:
        result = write_to_pg(
            conn,
            load,
            apply_schema=apply_schema,
        )
    finally:
        conn.close()

    if print_report:
        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False,
                default=str,
            )
        )

    return result


def main():
    import argparse
    import os

    cli = argparse.ArgumentParser(
        description=(
            "Incrementally upsert Gold data into PostgreSQL."
        )
    )

    cli.add_argument(
        "sample",
        help="Path to Gold JSON export",
    )

    cli.add_argument(
        "--dsn",
        default=os.environ.get("GOLD_PG_DSN"),
        help=(
            "PostgreSQL DSN or GOLD_PG_DSN environment variable"
        ),
    )

    cli.add_argument(
        "--registry",
        default=None,
        help="Optional specification registry path",
    )

    cli.add_argument(
        "--apply-schema",
        action="store_true",
        help=(
            "Explicitly execute pg_schema.sql before upserting. "
            "Do not use unless schema changes are intended."
        ),
    )

    cli.add_argument(
        "--no-schema",
        action="store_false",
        dest="apply_schema",
        default=False,
        help=(
            "Do not execute pg_schema.sql. "
            "This is the default serving-store contract."
        ),
    )

    args = cli.parse_args()

    if not args.dsn:
        cli.error(
            "No DSN supplied. Use --dsn or set GOLD_PG_DSN."
        )

    run(
        dsn=args.dsn,
        sample_path=args.sample,
        registry_path=args.registry,
        apply_schema=args.apply_schema,
    )


if __name__ == "__main__":
    main()
