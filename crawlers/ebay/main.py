from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from crawler.auth import TokenManager
from crawler.ebay_client import EbayAPIError, EbayClient
from crawler.item_detail import get_item
from crawler.mapper import map_item
from crawler.rate_limiter import DailyBudgetExhausted, DailyRateLimiter
from crawler.search import search_items
from crawler.state_store import ItemStateStore
from crawler.utils import setup_logger
from crawler.writer import write_batch, write_success


def _int_env(name: str, default: int) -> int:
    try:
        return max(1, int(os.getenv(name, str(default))))
    except ValueError:
        return default


def _load_config(root: Path) -> tuple[list[str], dict[str, list[str]]]:
    with (root / "config" / "marketplaces.yaml").open(encoding="utf-8") as file_obj:
        marketplace_config = yaml.safe_load(file_obj) or {}
    with (root / "config" / "keywords.yaml").open(encoding="utf-8") as file_obj:
        keyword_config = yaml.safe_load(file_obj) or {}
    primary = marketplace_config.get("primary", [])
    secondary = marketplace_config.get("secondary", []) if os.getenv("EBAY_INCLUDE_SECONDARY", "").lower() in {"1", "true", "yes"} else []
    return primary + secondary, keyword_config.get("categories", {})


def _failed_item(path: Path, marketplace: str, item_id: str, error: Exception) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file_obj:
        file_obj.write(json.dumps({"marketplace": marketplace, "item_id": item_id, "error": str(error)}) + "\n")


def main() -> int:
    root = Path(__file__).resolve().parent
    load_dotenv(root / ".env")
    parser = argparse.ArgumentParser(description="Incremental multi-marketplace eBay Browse API crawler")
    parser.add_argument("--category")
    parser.add_argument("--keyword")
    parser.add_argument("--max-items-per-keyword", type=int, default=_int_env("EBAY_MAX_ITEMS_PER_KEYWORD", 200))
    args = parser.parse_args()
    run_at = datetime.now(timezone.utc)
    batch_timestamp = run_at.strftime("%Y%m%dT%H%M%SZ")
    logger = setup_logger(root / "logs", f"ebay_crawler_{batch_timestamp}")
    logger.info("eBay crawl started at %s", run_at.isoformat())
    marketplaces, categories = _load_config(root)
    if args.category:
        if args.category not in categories:
            logger.error("Category is not configured: %s", args.category)
            return 1
        categories = {args.category: categories[args.category]}
    if args.keyword:
        categories = {name: [args.keyword] for name, values in categories.items() if args.keyword in values}
    if not categories:
        logger.error("No configured category/keyword matched the requested filters.")
        return 1
    database = root / "state" / "ebay.sqlite3"
    limiter = DailyRateLimiter(database, _int_env("DAILY_CALL_LIMIT", 5000), _int_env("SAFETY_MARGIN", 50))
    client = EbayClient(
        TokenManager(),
        limiter,
        base_url=os.getenv("EBAY_BROWSE_BASE_URL", "https://api.ebay.com/buy/browse/v1"),
    )
    state = ItemStateStore(database)
    failed_path = root / "failed_items.jsonl"
    output_base = Path(os.getenv("EBAY_OUTPUT_BASE_DIR", str(root / "landing" / "ebay" / "products")))
    for marketplace in marketplaces:
        candidates: dict[str, tuple[str, dict[str, Any]]] = {}
        for category, keywords in categories.items():
            for keyword in keywords:
                logger.info("Processing marketplace=%s category=%s keyword=%s", marketplace, category, keyword)
                offset = 0
                found = 0
                while found < args.max_items_per_keyword:
                    try:
                        response = search_items(client, marketplace, keyword, min(200, args.max_items_per_keyword - found), offset)
                    except DailyBudgetExhausted as exc:
                        logger.warning("%s", exc)
                        break
                    except EbayAPIError as exc:
                        logger.error("Search failed for %s/%s: %s", marketplace, keyword, exc)
                        break
                    summaries = response.get("itemSummaries", [])
                    if not summaries:
                        break
                    for summary in summaries:
                        item_id = summary.get("itemId")
                        if item_id:
                            candidates.setdefault(item_id, (category, summary))
                    found += len(summaries)
                    if not response.get("next") or len(summaries) == 0:
                        break
                    offset += len(summaries)
                logger.info("Found %s items for keyword=%s", found, keyword)
        records: list[dict[str, Any]] = []
        fetched = skipped = 0
        for item_id, (category, summary) in candidates.items():
            revision = summary.get("sellerItemRevision")
            previous = state.get(marketplace, item_id)
            try:
                if previous and previous["seller_item_revision"] == revision and previous.get("detail"):
                    detail = dict(previous["detail"])
                    detail.update({key: summary.get(key) for key in ("price", "marketingPrice", "estimatedAvailabilities") if key in summary})
                    skipped += 1
                else:
                    detail = get_item(client, marketplace, item_id)
                    fetched += 1
                state.upsert(marketplace, item_id, revision, detail)
                records.append(map_item(detail, marketplace, category))
            except DailyBudgetExhausted as exc:
                logger.warning("%s", exc)
                break
            except Exception as exc:
                logger.error("Item %s failed after retries: %s", item_id, exc)
                _failed_item(failed_path, marketplace, item_id, exc)
        jsonl_path, csv_path = write_batch(
            output_base, run_at.date().isoformat(), batch_timestamp, marketplace, records
        )
        logger.info("Wrote JSONL: %s", jsonl_path)
        logger.info("Wrote CSV: %s", csv_path)
        logger.info("Marketplace=%s records=%s getItem_calls=%s skipped=%s", marketplace, len(records), fetched, skipped)
    write_success(output_base, run_at.date().isoformat(), batch_timestamp)
    logger.info("eBay crawl finished; total calls used today=%s", limiter.calls_used())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
