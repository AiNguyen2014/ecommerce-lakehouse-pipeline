from __future__ import annotations

from typing import Any, Optional

from .ebay_client import EbayClient


def search_items(
    client: EbayClient,
    marketplace_id: str,
    keyword: str,
    limit: int = 200,
    offset: int = 0,
    category_ids: Optional[str] = None,
) -> dict[str, Any]:
    params: dict[str, Any] = {"q": keyword, "limit": min(200, max(1, limit)), "offset": max(0, offset)}
    if category_ids:
        params["category_ids"] = category_ids
    return client.request("/item_summary/search", marketplace_id, params)
