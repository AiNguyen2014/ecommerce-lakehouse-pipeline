import logging
import os
import argparse
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv

from config.keywords import EBAY_KEYWORDS
from crawler.auth import get_application_token
from crawler.ebay_client import EbayClient
from crawler.search import crawl_keyword
from crawler.utils import deduplicate_records, save_csv_file, save_json_file, setup_logger

DEFAULT_MAX_ITEMS_PER_KEYWORD = 100
DEFAULT_FETCH_ITEM_DETAILS = False
DEFAULT_MARKETPLACE_ID = "EBAY_US"


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name, "").strip()
    try:
        return max(1, int(value)) if value else default
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name, "").strip().lower()
    if not value:
        return default
    return value in {"1", "true", "yes", "on"}


def _valid_api_base_url(value: str) -> bool:
    parsed = urlparse(value)
    return parsed.scheme == "https" and parsed.netloc in {
        "api.sandbox.ebay.com",
        "api.ebay.com",
    } and not parsed.query and not parsed.fragment


def main() -> int:
    project_root = Path(__file__).resolve().parent
    load_dotenv(project_root / ".env")
    parser = argparse.ArgumentParser(description="Crawl eBay Browse API by keyword batch")
    parser.add_argument("--category", choices=sorted(EBAY_KEYWORDS), help="Only crawl one keyword category")
    parser.add_argument("--keyword", help="Only crawl one configured keyword")
    parser.add_argument("--batch-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--max-items", type=int, help="Override max items per keyword")
    args = parser.parse_args()

    logger = setup_logger(project_root / "logs", f"ebay_crawler_{args.run_id}")
    logger.info("[INFO] eBay crawler started.")

    client_id = os.getenv("EBAY_CLIENT_ID", "").strip()
    client_secret = os.getenv("EBAY_CLIENT_SECRET", "").strip()
    if not client_id or not client_secret:
        logger.error("[ERROR] Missing EBAY_CLIENT_ID or EBAY_CLIENT_SECRET. Copy .env.example to .env and fill in your sandbox credentials.")
        return 1

    base_url = os.getenv("EBAY_BASE_URL", "https://api.sandbox.ebay.com").strip().rstrip("/")
    if not _valid_api_base_url(base_url):
        logger.error(
            "[ERROR] Invalid EBAY_BASE_URL. Use https://api.sandbox.ebay.com "
            "for sandbox or https://api.ebay.com for production."
        )
        return 1
    marketplace_id = os.getenv("EBAY_MARKETPLACE_ID", DEFAULT_MARKETPLACE_ID).strip() or DEFAULT_MARKETPLACE_ID
    max_items_per_keyword = args.max_items or _env_int("EBAY_MAX_ITEMS_PER_KEYWORD", DEFAULT_MAX_ITEMS_PER_KEYWORD)
    fetch_item_details = _env_bool("EBAY_FETCH_ITEM_DETAILS", DEFAULT_FETCH_ITEM_DETAILS)
    try:
        token = get_application_token(
            token_url=f"{base_url}/identity/v1/oauth2/token",
            client_id=client_id,
            client_secret=client_secret,
        )
    except Exception as exc:
        logger.error("[ERROR] Authentication failed: %s", exc)
        return 1

    client = EbayClient(
        access_token=token,
        base_url=base_url,
        marketplace_id=marketplace_id,
        timeout=30,
        max_retries=3,
    )

    all_records = []
    selected_keywords = {args.category: EBAY_KEYWORDS[args.category]} if args.category else EBAY_KEYWORDS
    if args.keyword:
        selected_keywords = {
            category: [args.keyword]
            for category, keywords in selected_keywords.items()
            if args.keyword in keywords
        }
        if not selected_keywords:
            logger.error("[ERROR] Keyword is not configured: %s", args.keyword)
            return 1
    raw_base_dir = project_root / "data" / "raw" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
    for category, keywords in selected_keywords.items():
        logger.info("[INFO] Processing category: %s", category)
        for keyword in keywords:
            logger.info("[INFO] Searching keyword: %s", keyword)
            result = crawl_keyword(
                client=client,
                keyword=keyword,
                max_items=max_items_per_keyword,
                fetch_item_details=fetch_item_details,
                marketplace_id=marketplace_id,
                raw_base_dir=str(raw_base_dir / category),
            )
            all_records.extend(result.get("records", []))

    unique_records = deduplicate_records(all_records)
    logger.info("[INFO] Total unique items: %s", len(unique_records))

    processed_dir = project_root / "data" / "processed" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
    processed_json_path = processed_dir / "ebay_products.json"
    processed_csv_path = processed_dir / "ebay_products.csv"

    save_json_file(processed_json_path, unique_records)
    save_csv_file(processed_csv_path, unique_records)
    logger.info("[INFO] Processed data saved to %s and %s.", processed_json_path, processed_csv_path)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
