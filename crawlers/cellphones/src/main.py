"""CLI crawl category CellphoneS."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.categories import CATEGORIES
from src.crawler import crawl_html
from src.product_detail_crawler import crawl_product_details
from src.parser import export_products, parse_html


def main() -> None:
    parser = argparse.ArgumentParser(description="Crawl va parse du lieu CellphoneS")
    parser.add_argument("category", choices=sorted(CATEGORIES), help="Category can crawl")
    parser.add_argument("--parse-only", action="store_true", help="Parse HTML da luu, khong tai lai")
    parser.add_argument("--max-clicks", type=int, default=100, help="So lan click Xem them toi da")
    parser.add_argument("--delay-ms", type=int, default=1000, help="Thoi gian doi sau moi lan click")
    parser.add_argument("--max-details", type=int, default=None, help="So trang chi tiet toi da, mac dinh tat ca")
    parser.add_argument("--listing-only", action="store_true", help="Chi lay du lieu tren trang danh muc")
    parser.add_argument("--batch-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = parser.parse_args()

    log_dir = PROJECT_ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.FileHandler(log_dir / f"crawler_{args.run_id}.log", encoding="utf-8"),
            logging.StreamHandler(),
        ],
        force=True,
    )
    raw_dir = PROJECT_ROOT / "data" / "raw" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
    processed_dir = PROJECT_ROOT / "data" / "processed" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
    html_path = raw_dir / f"{args.category}.html"
    if not args.parse_only:
        html_path = crawl_html(
            CATEGORIES[args.category],
            raw_dir,
            filename_stem=args.category,
            max_clicks=args.max_clicks,
            delay_ms=args.delay_ms,
        )
    if not html_path.exists():
        parser.error(f"Khong tim thay HTML: {html_path}")

    products = parse_html(html_path)
    if not args.parse_only and not args.listing_only:
        crawl_product_details(products, delay_ms=args.delay_ms, max_products=args.max_details)
    json_path, csv_path = export_products(products, processed_dir, args.category)
    print(f"Da parse {len(products)} san pham")
    print(f"JSON: {json_path}")
    print(f"CSV:  {csv_path}")


if __name__ == "__main__":
    main()
