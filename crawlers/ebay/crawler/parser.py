from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


def _safe_get(mapping: Optional[Dict[str, Any]], *keys: str) -> Any:
    if not isinstance(mapping, dict):
        return None
    value: Any = mapping
    for key in keys:
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    return value


def _as_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        if isinstance(value, (int, float)):
            return float(value)
        return float(str(value).replace(",", ""))
    except (TypeError, ValueError):
        return None


def _coalesce(*values: Any) -> Any:
    for value in values:
        if value is not None:
            return value
    return None


def normalize_item_record(raw_item: Dict[str, Any], keyword: str, marketplace: str = "EBAY_US") -> Dict[str, Any]:
    """Normalize a raw eBay item summary/detail payload into the project's schema."""
    if not isinstance(raw_item, dict):
        return {
            "source": "ebay",
            "marketplace": marketplace,
            "keyword": keyword,
            "item_id": None,
            "title": None,
            "brand": None,
            "category": None,
            "category_id": None,
            "price": None,
            "currency": None,
            "condition": None,
            "seller_username": None,
            "seller_feedback_percentage": None,
            "seller_feedback_score": None,
            "shipping_cost": None,
            "shipping_currency": None,
            "item_web_url": None,
            "image_url": None,
            "buying_options": None,
            "location": None,
            "item_creation_date": None,
            "item_end_date": None,
            "crawl_timestamp": datetime.now(timezone.utc).isoformat(),
        }

    item_id = raw_item.get("itemId") or raw_item.get("id") or raw_item.get("item_id")
    title = raw_item.get("title")
    brand = _coalesce(
        raw_item.get("brand"),
        _safe_get(raw_item, "brand", "name"),
        _safe_get(raw_item, "brand", "brandName"),
    )

    category = _coalesce(
        _safe_get(raw_item, "category", "categoryName"),
        _safe_get(raw_item, "primaryCategory", "categoryName"),
        _safe_get(raw_item, "primaryCategory", "title"),
        _safe_get(raw_item, "category", "title"),
    )
    category_id = _coalesce(
        _safe_get(raw_item, "category", "categoryId"),
        _safe_get(raw_item, "primaryCategory", "categoryId"),
        raw_item.get("categoryId"),
    )

    price_info = raw_item.get("price") or {}
    if not isinstance(price_info, dict):
        price_info = {}
    price_value = price_info.get("value")
    price_currency = price_info.get("currency")

    condition = _coalesce(raw_item.get("condition"), _safe_get(raw_item, "condition", "conditionDisplayName"))
    seller = raw_item.get("seller") or {}
    if not isinstance(seller, dict):
        seller = {}
    seller_username = _coalesce(seller.get("username"), seller.get("sellerName"))
    seller_feedback_percentage = _coalesce(
        seller.get("feedbackPercentage"),
        _safe_get(seller, "feedbackInfo", "feedbackPercentage"),
    )
    seller_feedback_score = _coalesce(
        seller.get("feedbackScore"),
        _safe_get(seller, "feedbackInfo", "feedbackScore"),
    )

    shipping = raw_item.get("shippingOptions") or raw_item.get("shipping") or {}
    if isinstance(shipping, list):
        shipping = shipping[0] if shipping else {}
    if not isinstance(shipping, dict):
        shipping = {}
    shipping_cost_value = _coalesce(
        _safe_get(shipping, "shippingCost", "value"),
        shipping.get("costValue"),
        shipping.get("shippingCost"),
    )
    shipping_currency = _coalesce(
        _safe_get(shipping, "shippingCost", "currency"),
        shipping.get("currency"),
        price_currency,
    )

    item_web_url = _coalesce(raw_item.get("itemWebUrl"), raw_item.get("itemWebURL"), _safe_get(raw_item, "itemWebUrl"))
    image_url = _coalesce(
        _safe_get(raw_item, "image", "imageUrl"),
        raw_item.get("imageUrl"),
        _safe_get(raw_item, "gallery", "imageUrl"),
    )
    buying_options = _coalesce(raw_item.get("buyingOptions"), _safe_get(raw_item, "buyingOptions"))

    item_location = raw_item.get("itemLocation") or {}
    if not isinstance(item_location, dict):
        item_location = {}
    location = _coalesce(item_location.get("city"), item_location.get("country"), item_location.get("location"))

    item_creation_date = _coalesce(raw_item.get("itemCreationDate"), raw_item.get("createdDate"))
    item_end_date = _coalesce(raw_item.get("itemEndDate"), raw_item.get("endDate"))

    return {
        "source": "ebay",
        "marketplace": marketplace,
        "keyword": keyword,
        "item_id": item_id,
        "title": title,
        "brand": brand,
        "category": category,
        "category_id": category_id,
        "price": _as_float(price_value),
        "currency": price_currency,
        "condition": condition,
        "seller_username": seller_username,
        "seller_feedback_percentage": seller_feedback_percentage,
        "seller_feedback_score": seller_feedback_score,
        "shipping_cost": _as_float(shipping_cost_value),
        "shipping_currency": shipping_currency,
        "item_web_url": item_web_url,
        "image_url": image_url,
        "buying_options": buying_options,
        "location": location,
        "item_creation_date": item_creation_date,
        "item_end_date": item_end_date,
        "crawl_timestamp": datetime.now(timezone.utc).isoformat(),
    }
