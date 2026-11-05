"""Map FPT Shop parser records to the shared crawler schema."""

from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any

STANDARD_FIELDS = [
    "source", "marketplace", "category", "item_id", "brand", "sku",
    "product_name", "original_price", "discount_percent", "price",
    "currency", "condition", "stock_quantity", "specifications",
    "description", "rating", "review_count", "is_pre_order",
    "buying_options", "image_url", "product_url", "crawler_at",
]


def _none(value: Any) -> Any:
    return None if value in (None, "") else value


def _number(value: Any) -> float | int | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return value
    cleaned = re.sub(r"[^0-9,.\-]", "", str(value).replace(".", "").replace(",", "."))
    try:
        result = float(cleaned)
    except ValueError:
        return None
    return int(result) if result.is_integer() else result


def _rating(value: Any) -> float | int | None:
    """Rating is a decimal magnitude, not a VND price.

    _number() treats '.' as a Vietnamese thousands separator ("26.490.000"),
    which is correct for prices but corrupts scores: "4.9" became 49. Preserve
    the decimal point here. No range clamping - out-of-scale values stay as-is
    so the Silver DQ layer can flag them (fail-closed contract).
    """
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return value
    match = re.search(r"\d+(?:[.,]\d+)?", str(value))
    if not match:
        return None
    try:
        result = float(match.group(0).replace(",", "."))
    except ValueError:
        return None
    return int(result) if result.is_integer() else result


def _discount(value: Any, original: Any, current: Any) -> float | None:
    parsed = _number(value)
    if parsed is not None:
        return round(abs(parsed), 1)
    old, price = _number(original), _number(current)
    if old and old > 0 and price is not None:
        return round((old - price) / old * 100, 1)
    return None


def map_product(product: dict[str, Any], fetched_at: datetime | None = None) -> dict[str, Any]:
    timestamp = fetched_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    sku = _none(product.get("sku"))
    current = _number(product.get("price"))
    original = _number(product.get("original_price"))
    images = product.get("images")
    image_url = images[0] if isinstance(images, list) and images else product.get("image_url")
    return {
        "source": "fptshop",
        "marketplace": "VN",
        "category": _none(product.get("category")),
        "item_id": _none(product.get("product_id") or product.get("id") or sku),
        "brand": _none(product.get("brand")),
        "sku": sku,
        "product_name": _none(product.get("product_name")),
        "original_price": original,
        "discount_percent": _discount(product.get("discount_percent", product.get("discount")), original, current),
        "price": current,
        "currency": "VND",
        "condition": "New",
        "stock_quantity": _number(product.get("stock_quantity")),
        "specifications": _none(product.get("specifications")),
        "description": _none(product.get("description")),
        "rating": _rating(product.get("rating")),
        "review_count": _number(product.get("review_count")),
        "is_pre_order": bool(product.get("is_pre_order", False)),
        "buying_options": ["FIXED_PRICE"],
        "image_url": _none(image_url),
        "product_url": _none(product.get("product_url")),
        "crawler_at": timestamp.astimezone(timezone.utc).isoformat(),
    }
