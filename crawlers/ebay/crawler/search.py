import logging
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from .ebay_client import EbayClient, EbayAPIError
from .parser import normalize_item_record
from .utils import ensure_directory, save_json_file

logger = logging.getLogger(__name__)


def crawl_keyword(
    client: EbayClient,
    keyword: str,
    max_items: int = 100,
    fetch_item_details: bool = False,
    marketplace_id: str = "EBAY_US",
    raw_base_dir: str = "raw/ebay",
) -> Dict[str, Any]:
    """Crawl a single keyword with pagination and optional item detail fetching."""
    seen_ids: Set[str] = set()
    records: List[Dict[str, Any]] = []
    record_indexes: Dict[str, int] = {}
    raw_batch: List[Dict[str, Any]] = []
    offset = 0
    total_retrieved = 0
    page_number = 1

    while total_retrieved < max_items:
        try:
            response = client.search_items(
                keyword=keyword,
                limit=min(100, max_items - total_retrieved),
                offset=offset,
            )
        except (EbayAPIError, ValueError) as exc:
            logger.error("[ERROR] Search failed for keyword '%s' at offset %s: %s", keyword, offset, exc)
            break

        item_summaries = response.get("itemSummaries", [])
        if not item_summaries:
            logger.info("[INFO] No more results for keyword '%s' at offset=%s.", keyword, offset)
            break

        for item in item_summaries:
            normalized = normalize_item_record(item, keyword, marketplace_id)
            item_id = normalized.get("item_id")
            if not item_id:
                continue
            if item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            record_indexes[item_id] = len(records)
            records.append(normalized)
            raw_batch.append(item)
            total_retrieved += 1
            if total_retrieved >= max_items:
                break

        logger.info("[INFO] Keyword '%s' page %s retrieved %s items.", keyword, page_number, len(item_summaries))

        if total_retrieved >= max_items:
            break

        next_page = response.get("next")
        if not next_page:
            break

        offset = int(response.get("offset", offset)) + len(item_summaries)
        page_number += 1

    if raw_batch:
        ensure_directory(raw_base_dir)
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
        raw_file_path = f"{raw_base_dir}/search_{keyword.replace(' ', '_')}_{timestamp}.json"
        save_json_file(raw_file_path, {"keyword": keyword, "items": raw_batch})

    if fetch_item_details:
        detailed_records: List[Dict[str, Any]] = []
        for item in raw_batch:
            item_id = item.get("itemId")
            if not item_id:
                continue
            try:
                detail = client.get_item(item_id)
            except (EbayAPIError, ValueError) as exc:
                logger.error("[ERROR] Item detail fetch failed for %s: %s", item_id, exc)
                continue
            normalized_detail = normalize_item_record(detail, keyword, marketplace_id)
            detail_item_id = normalized_detail.get("item_id")
            if detail_item_id:
                if detail_item_id in record_indexes:
                    records[record_indexes[detail_item_id]] = normalized_detail
                    detailed_records.append(normalized_detail)
                else:
                    seen_ids.add(detail_item_id)
                    record_indexes[detail_item_id] = len(records)
                    records.append(normalized_detail)
                    detailed_records.append(normalized_detail)

        if detailed_records:
            timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
            save_json_file(f"{raw_base_dir}/item_detail_{keyword.replace(' ', '_')}_{timestamp}.json", {"keyword": keyword, "items": detailed_records})

    return {
        "keyword": keyword,
        "records": records,
        "total_retrieved": len(records),
    }


def crawl_keywords(
    client: EbayClient,
    keywords: Iterable[str],
    max_items_per_keyword: int = 100,
    fetch_item_details: bool = False,
    marketplace_id: str = "EBAY_US",
    raw_base_dir: str = "raw/ebay",
) -> List[Dict[str, Any]]:
    """Retrieve search results for multiple keywords."""
    all_records: List[Dict[str, Any]] = []
    for keyword in keywords:
        logger.info("[INFO] Searching keyword: %s", keyword)
        result = crawl_keyword(
            client=client,
            keyword=keyword,
            max_items=max_items_per_keyword,
            fetch_item_details=fetch_item_details,
            marketplace_id=marketplace_id,
            raw_base_dir=raw_base_dir,
        )
        all_records.extend(result.get("records", []))
    return all_records
