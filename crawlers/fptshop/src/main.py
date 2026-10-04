"""CLI crawl du lieu san pham FPT Shop."""

import argparse
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from config.categories import CATEGORIES
from src.crawler import build_session, crawl_category, crawl_product_detail
from src.parser import parse_product_detail_page, write_processed_data

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    if value in (None, ""):
        return default
    try:
        return int(value)
    except ValueError:
        return default


def configure_logging(run_id: str) -> None:
    log_dir = PROJECT_ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[
            logging.FileHandler(log_dir / f"crawler_{run_id}.log", encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )


def merge_product(existing: dict, new_item: dict) -> dict:
    categories = set()
    if existing.get("categories"):
        categories.update(existing["categories"])
    if existing.get("category"):
        categories.add(existing["category"])
    if new_item.get("categories"):
        categories.update(new_item["categories"])
    if new_item.get("category"):
        categories.add(new_item["category"])
    merged = {**existing, **new_item}
    merged["categories"] = sorted(categories)
    if existing.get("category") is None and new_item.get("category"):
        merged["category"] = new_item["category"]
    elif not merged.get("category") and categories:
        merged["category"] = sorted(categories)[0]
    return merged


def main() -> None:
    batch_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    parser = argparse.ArgumentParser(description="Crawler du lieu san pham FPT Shop")
    parser.add_argument("--category", choices=sorted(CATEGORIES), help="Danh muc can crawl; neu khong chon thi crawl tat ca")
    parser.add_argument("--max-products", type=int, default=_int_env("MAX_PRODUCTS", 0), help="So san pham toi da moi category, gia tri 0 = khong gioi han")
    parser.add_argument("--max-pages", type=int, default=_int_env("MAX_PAGES", 10), help="So trang toi da tren moi category")
    parser.add_argument("--batch-date", default=batch_date)
    parser.add_argument("--run-id", default=run_id)
    args = parser.parse_args()
    configure_logging(args.run_id)
    raw_dir = PROJECT_ROOT / "data" / "raw" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"

    chosen_categories = [args.category] if args.category else sorted(CATEGORIES)
    session = build_session()
    seen_by_url: dict[str, dict] = {}
    all_products: list[dict] = []

    for category_name in chosen_categories:
        category_url = CATEGORIES[category_name]
        logging.info("=== Start crawling category: %s (%s) ===", category_name, category_url)

        product_urls = crawl_category(
            category_name,
            category_url,
            max_products=args.max_products if args.max_products > 0 else None,
            max_pages=args.max_pages,
            session=session,
            raw_dir=raw_dir,
        )

        for product_url in product_urls:
            try:
                html = crawl_product_detail(product_url, category_name, session=session, raw_dir=raw_dir)
            except Exception:
                logging.exception("Unexpected detail crawl failure for %s", product_url)
                continue
            if not html:
                logging.warning("No HTML returned for product %s", product_url)
                continue

            product = parse_product_detail_page(html, product_url, category_name)
            if not product:
                logging.warning("Could not parse product detail for %s", product_url)
                continue

            if product_url in seen_by_url:
                seen_by_url[product_url] = merge_product(seen_by_url[product_url], product)
            else:
                seen_by_url[product_url] = product

    all_products = list(seen_by_url.values())
    processed_dir = PROJECT_ROOT / "data" / "processed" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
    write_processed_data(all_products, processed_dir)

    logging.info("Total unique products parsed: %s", len(all_products))
    print(f"Da crawl thanh cong {len(all_products)} san pham")
    print(f"JSON: {processed_dir / 'products.json'}")
    print(f"CSV: {processed_dir / 'products.csv'}")


if __name__ == "__main__":
    main()
