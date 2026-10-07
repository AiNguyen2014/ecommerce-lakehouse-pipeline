"""Command-line entry point for crawling Phong Vu category pages."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

if __package__ in {None, ""}:
	sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
	from config.categories import CATEGORIES
	from src.crawler import PhongVuCrawler
	from src.parser import parse_categories
else:
	from config.categories import CATEGORIES
	from .crawler import PhongVuCrawler
	from .parser import parse_categories


def build_parser() -> argparse.ArgumentParser:
	"""Build the command-line argument parser."""
	parser = argparse.ArgumentParser(
		description="Crawl and save raw HTML from Phong Vu category pages."
	)
	parser.add_argument(
		"--category",
		choices=["all", *CATEGORIES],
		default="all",
		help="Category to crawl (default: all).",
	)
	parser.add_argument("--batch-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
	parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
	return parser


def configure_logging() -> None:
	log_dir = Path(__file__).resolve().parent.parent / "logs"
	log_dir.mkdir(parents=True, exist_ok=True)
	logging.basicConfig(
		level=logging.INFO,
		format="%(asctime)s %(levelname)s %(name)s %(message)s",
		handlers=[
			logging.FileHandler(log_dir / f"crawler_{datetime.now(timezone.utc):%Y%m%d}.log", encoding="utf-8"),
			logging.StreamHandler(),
		],
		force=True,
	)


def crawl_categories(category: str, batch_date: str, run_id: str) -> int:
	"""Fetch selected category pages and return the number saved."""
	selected_categories = (
		CATEGORIES if category == "all" else {category: CATEGORIES[category]}
	)
	crawler = PhongVuCrawler()
	raw_dir = Path(__file__).resolve().parent.parent / "data" / "raw" / f"batch_date={batch_date}" / f"run_id={run_id}"
	saved_count = 0

	for category_name, url in selected_categories.items():
		html = crawler.fetch_page(url)
		if not html:
			print(f"[WARNING] Skipped {category_name}: no HTML received")
			continue

		crawler.save_raw_html(html, raw_dir / f"{category_name}.html")
		saved_count += 1

	return saved_count


def main() -> int:
	"""Parse arguments, run the crawler, and return a process exit code."""
	configure_logging()
	args = build_parser().parse_args()
	saved_count = crawl_categories(args.category, args.batch_date, args.run_id)
	project_root = Path(__file__).resolve().parent.parent
	raw_dir = project_root / "data" / "raw" / f"batch_date={args.batch_date}" / f"run_id={args.run_id}"
	processed_dir = project_root / "data" / "processed" / f"ingest_date={args.batch_date}" / f"batch={args.run_id}"
	if saved_count:
		parse_categories(raw_dir, processed_dir)
	logging.getLogger("phongvu_crawler").info("Crawled and saved %s category page(s)", saved_count)
	return 0 if saved_count else 1


if __name__ == "__main__":
	raise SystemExit(main())
