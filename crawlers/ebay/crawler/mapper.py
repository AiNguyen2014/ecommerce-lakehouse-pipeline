from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Optional

SCHEMA_FIELDS = [
    "source", "marketplace", "category", "item_id", "brand", "sku", "product_name",
    "original_price", "discount_percent", "price", "currency", "condition",
    "stock_quantity", "specifications", "description", "rating", "review_count",
    "is_pre_order", "buying_options", "image_url", "product_url", "crawler_at",
]


def _json_array(value: Any) -> Optional[str]:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _money(value: Any) -> Any:
    return value.get("value") if isinstance(value, dict) else None


def map_item(
    raw_item: dict[str, Any],
    marketplace: str,
    category: str,
    fetched_at: Optional[str] = None,
) -> dict[str, Any]:
    price = raw_item.get("price") if isinstance(raw_item.get("price"), dict) else {}
    marketing = raw_item.get("marketingPrice") if isinstance(raw_item.get("marketingPrice"), dict) else {}
    original = raw_item.get("itemOriginalPrice")
    availability = raw_item.get("estimatedAvailabilities")
    stock = availability[0].get("estimatedAvailableQuantity") if isinstance(availability, list) and availability and isinstance(availability[0], dict) else None
    aspects = raw_item.get("localizedAspects")
    brand = raw_item.get("brand") or raw_item.get("inferredBrand")
    record = {
        "source": "ebay",
        "marketplace": marketplace,
        "category": category,
        "item_id": raw_item.get("itemId"),
        "brand": brand,
        "sku": raw_item.get("sku"),
        "product_name": raw_item.get("title"),
        "original_price": _money(original),
        "discount_percent": marketing.get("discountPercentage"),
        "price": _money(price),
        "currency": price.get("currency"),
        "condition": raw_item.get("condition"),
        "stock_quantity": stock,
        "specifications": _json_array(aspects),
        "description": raw_item.get("description"),
        "rating": None,
        "review_count": None,
        "is_pre_order": False,
        "buying_options": _json_array(raw_item.get("buyingOptions")),
        "image_url": (raw_item.get("image") or {}).get("imageUrl") if isinstance(raw_item.get("image"), dict) else None,
        "product_url": raw_item.get("itemWebUrl"),
        "crawler_at": fetched_at or datetime.now(timezone.utc).isoformat(),
    }
    return {field: record.get(field) for field in SCHEMA_FIELDS}
