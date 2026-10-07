"""Map Phong Vu parser records to the shared crawler schema."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


STANDARD_FIELDS = [
	"source",
	"marketplace",
	"category",
	"item_id",
	"brand",
	"sku",
	"product_name",
	"original_price",
	"discount_percent",
	"price",
	"currency",
	"condition",
	"stock_quantity",
	"specifications",
	"description",
	"rating",
	"review_count",
	"is_pre_order",
	"buying_options",
	"image_url",
	"product_url",
	"crawler_at",
]


def _value_or_none(value: Any) -> Any:
	return None if value in (None, "") else value


def map_product(product: dict[str, Any], fetched_at: datetime | None = None) -> dict[str, Any]:
	"""Return one Phong Vu product using the exact shared field order."""
	sku = _value_or_none(product.get("sku"))
	timestamp = fetched_at or datetime.now(timezone.utc)
	if timestamp.tzinfo is None:
		timestamp = timestamp.replace(tzinfo=timezone.utc)

	return {
		"source": "phongvu",
		"marketplace": "VN",
		"category": _value_or_none(product.get("category")),
		"item_id": _value_or_none(product.get("product_id") or product.get("id") or sku),
		"brand": _value_or_none(product.get("brand")),
		"sku": sku,
		"product_name": _value_or_none(product.get("name")),
		"original_price": _value_or_none(product.get("original_price")),
		"discount_percent": _value_or_none(product.get("discount_percent")),
		"price": _value_or_none(product.get("price")),
		"currency": "VND",
		"condition": "New",
		"stock_quantity": _value_or_none(product.get("stock_quantity")),
		"specifications": _value_or_none(product.get("specifications")),
		"description": _value_or_none(product.get("description")),
		"rating": _value_or_none(product.get("rating")),
		"review_count": _value_or_none(product.get("review_count")),
		"is_pre_order": bool(product.get("is_pre_order", False)),
		"buying_options": ["FIXED_PRICE"],
		"image_url": _value_or_none(product.get("image_url")),
		"product_url": _value_or_none(product.get("product_url")),
		"crawler_at": timestamp.astimezone(timezone.utc).isoformat(),
	}
