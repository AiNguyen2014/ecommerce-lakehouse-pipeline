from __future__ import annotations

from typing import Any
from urllib.parse import quote

from .ebay_client import EbayClient


def get_item(client: EbayClient, marketplace_id: str, item_id: str) -> dict[str, Any]:
    return client.request(
        f"/item/{quote(item_id, safe='')}",
        marketplace_id,
        {"fieldgroups": "PRODUCT,ADDITIONAL_SELLER_DETAILS"},
    )
