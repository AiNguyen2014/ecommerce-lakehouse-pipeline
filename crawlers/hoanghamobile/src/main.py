"""CLI for the Hoang Ha Mobile crawler."""
from __future__ import annotations

import argparse
import logging
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.categories import CATEGORIES
from src.crawler import build_session, crawl_category
from src.product_detail_crawler import crawl_product_detail
from src.parser import export_products

PROJECT_ROOT = Path(__file__).resolve().parents[1]
logger = logging.getLogger("hoanghamobile_crawler")


def segment(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value):
        raise argparse.ArgumentTypeError("Use letters, digits, hyphen, underscore or dot")
    return value


def positive(value):
    value = int(value)
    if value <= 0:
        raise argparse.ArgumentTypeError("Must be greater than zero")
    return value


def nonnegative(value):
    value = int(value)
    if value < 0:
        raise argparse.ArgumentTypeError("Must be nonnegative")
    return value


def batch_date(value):
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD")
    return segment(value)


def build_parser():
    now = datetime.now(timezone.utc)
    parser = argparse.ArgumentParser(description="Crawl Hoang Ha Mobile products")
    parser.add_argument("--category", choices=["all", *CATEGORIES], default="all")
    parser.add_argument("--max-pages", type=positive, default=10)
    parser.add_argument("--max-products", type=nonnegative, default=0,
                        help="Limit per category; 0 means unlimited")
    parser.add_argument("--listing-only", action="store_true")
    parser.add_argument("--parse-only", action="store_true",
                        help="Read cached listing/detail HTML; use the original batch date and run ID")
    parser.add_argument("--timeout", type=positive, default=30)
    parser.add_argument("--max-retries", type=nonnegative, default=3)
    parser.add_argument("--delay-ms", type=nonnegative, default=1000)
    parser.add_argument("--batch-date", type=batch_date, default=now.strftime("%Y-%m-%d"))
    parser.add_argument("--run-id", type=segment, default=now.strftime("%Y%m%dT%H%M%SZ"))
    return parser


def main():
    args = build_parser().parse_args()
    log_dir = PROJECT_ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s",
                        handlers=[logging.FileHandler(log_dir / f"crawler_{args.run_id}.log", encoding="utf-8"),
                                  logging.StreamHandler()], force=True)
    raw_dir = PROJECT_ROOT / "data/raw" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
    output_dir = PROJECT_ROOT / "data/processed" / f"ingest_date={args.batch_date}" / f"batch={args.run_id}"
    # A rerun must not retain the completion marker of a previous successful run.
    (output_dir / "_SUCCESS").unlink(missing_ok=True)
    selected = CATEGORIES if args.category == "all" else {args.category: CATEGORIES[args.category]}
    options = {"timeout": args.timeout, "max_retries": args.max_retries, "delay": args.delay_ms / 1000}
    products = {}
    try:
        with build_session() as session:
            for category, url in selected.items():
                records = crawl_category(category, url, raw_dir, session,
                                         max_pages=args.max_pages, max_products=args.max_products,
                                         parse_only=args.parse_only, **options)
                for product in records:
                    if product["product_url"] in products:
                        continue
                    if not args.listing_only:
                        product = crawl_product_detail(product, raw_dir, session,
                                                       parse_only=args.parse_only, **options)
                    products[product["product_url"]] = product
        if not products:
            raise ValueError("No products parsed; batch has no completion marker")
        paths = export_products(list(products.values()), output_dir)
    except (OSError, ValueError, RuntimeError) as error:
        logger.exception("Batch failed: %s", error)
        return 1
    print(f"Parsed {len(products)} unique products")
    for path in paths:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
