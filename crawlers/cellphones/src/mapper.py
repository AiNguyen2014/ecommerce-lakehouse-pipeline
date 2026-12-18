"""Map CellphoneS parser records to the shared crawler schema."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from common.text_cleaning import clean_text, clean_tree

STANDARD_FIELDS = [
    "source", "marketplace", "category", "item_id", "brand", "sku",
    "product_name", "original_price", "discount_percent", "price",
    "currency", "condition", "stock_quantity", "specifications",
    "description", "rating", "review_count", "is_pre_order",
    "buying_options", "image_url", "product_url", "crawler_at",
]


def _none(value: Any) -> Any:
    return None if value in (None, "") else value


def map_product(product: dict[str, Any], fetched_at: datetime | None = None) -> dict[str, Any]:
    timestamp = fetched_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    sku = _none(product.get("sku"))
    return {
        "source": "cellphones",
        "marketplace": "VN",
        "category": _none(product.get("category")),
        "item_id": _none(product.get("product_id") or product.get("id") or sku),
        "brand": _none(product.get("brand")),
        "sku": sku,
        "product_name": _none(product.get("name")),
        "original_price": _none(product.get("original_price")),
        "discount_percent": _none(product.get("discount_percent")),
        "price": _none(product.get("price")),
        "currency": "VND",
        "condition": "New",
        "stock_quantity": _none(product.get("stock_quantity")),
        "specifications": _none(clean_tree(product.get("specifications"))),
        "description": _none(clean_text(product.get("description"))),
        "rating": _none(product.get("rating")),
        "review_count": _none(product.get("review_count")),
        "is_pre_order": bool(product.get("is_pre_order", False)),
        "buying_options": ["FIXED_PRICE"],
        "image_url": _none(product.get("image_url")),
        "product_url": _none(product.get("product_url")),
        "crawler_at": timestamp.astimezone(timezone.utc).isoformat(),
    }
