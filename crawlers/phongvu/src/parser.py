"""Parse product data embedded in Phong Vu category HTML files."""

from __future__ import annotations

import argparse
import json
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

from .mapper import map_product
from .writer import write_batch


PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


class _NextDataParser(HTMLParser):
	"""Extract the JSON payload from the __NEXT_DATA__ script tag."""

	def __init__(self) -> None:
		super().__init__()
		self._inside_next_data = False
		self._chunks: list[str] = []

	@property
	def payload(self) -> str:
		return "".join(self._chunks)

	def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
		if tag != "script":
			return
		attributes = dict(attrs)
		self._inside_next_data = attributes.get("id") == "__NEXT_DATA__"

	def handle_data(self, data: str) -> None:
		if self._inside_next_data:
			self._chunks.append(data)

	def handle_endtag(self, tag: str) -> None:
		if tag == "script":
			self._inside_next_data = False


def _load_next_data(html_path: Path) -> dict[str, Any]:
	"""Load the Next.js page payload from one HTML file."""
	html = html_path.read_text(encoding="utf-8")
	parser = _NextDataParser()
	parser.feed(html)
	if not parser.payload:
		raise ValueError(f"__NEXT_DATA__ not found in {html_path.name}")

	data = json.loads(parser.payload)
	if not isinstance(data, dict):
		raise ValueError(f"Invalid __NEXT_DATA__ payload in {html_path.name}")
	return data


def _product_url(product: dict[str, Any]) -> str:
	link = product.get("link", {})
	path = link.get("as", {}).get("pathname", "")
	return f"https://phongvu.vn{path}" if path else ""


def _discount_percent(value: Any, price: dict[str, Any]) -> float | None:
	"""Convert Phong Vu's signed display discount to a canonical magnitude."""
	if value not in (None, ""):
		try:
			numeric = float(str(value).strip().rstrip("%").replace(",", "."))
			if numeric == numeric and numeric not in (float("inf"), float("-inf")):
				return abs(numeric)
		except (TypeError, ValueError):
			pass
	latest, retail = price.get("latestPrice"), price.get("supplierRetailPrice")
	if isinstance(latest, (int, float)) and isinstance(retail, (int, float)) and retail > 0 and latest <= retail:
		return round((retail - latest) / retail * 100, 1)
	return None


def normalize_product(product: dict[str, Any], category: str) -> dict[str, Any]:
	"""Convert the website product object into a stable output schema."""
	price = product.get("price") or {}
	brand = product.get("brand") or {}
	product_categories = product.get("categories") or []

	return {
		"category": category,
		"sku": product.get("sku", ""),
		"name": product.get("name", ""),
		"brand": brand.get("name", ""),
		"price": price.get("latestPrice"),
		"original_price": price.get("supplierRetailPrice"),
		"discount_percent": _discount_percent(price.get("discountPercent"), price),
		"stock_quantity": product.get("stockQuantity"),
		"rating": product.get("averageRating"),
		"image_url": product.get("imageUrl", ""),
		"product_url": _product_url(product),
		"is_pre_order": product.get("isPreOrder", False),
		"category_names": [item.get("name", "") for item in product_categories],
	}


def parse_category_file(html_path: Path) -> list[dict[str, Any]]:
	"""Parse all products from one category HTML file."""
	data = _load_next_data(html_path)
	page_props = data.get("props", {}).get("pageProps", {})
	products = page_props.get("serverProducts", [])
	if not isinstance(products, list):
		return []

	category = html_path.stem
	return [
		normalize_product(product, category)
		for product in products
		if isinstance(product, dict)
	]


def parse_categories(
	raw_dir: Path = RAW_DIR,
	processed_dir: Path = PROCESSED_DIR,
	) -> list[dict[str, Any]]:
	"""Parse raw category files and write one standardized batch."""
	all_products: list[dict[str, Any]] = []

	for html_path in sorted(raw_dir.rglob("*.html")):
		try:
			products = parse_category_file(html_path)
		except (OSError, ValueError, json.JSONDecodeError) as error:
			print(f"[ERROR] Could not parse {html_path.name}: {error}")
			continue

		all_products.extend(products)
		print(f"[INFO] Parsed {len(products)} products from {html_path.name}")

	standardized = [map_product(product) for product in all_products]
	write_batch(standardized, processed_dir)
	print(f"[INFO] Saved {len(standardized)} products to {processed_dir}")
	return standardized


def main() -> int:
	"""Parse raw HTML files from the command line."""
	parser = argparse.ArgumentParser(
		description="Parse Phong Vu category HTML files into JSON and CSV."
	)
	parser.add_argument("--input", type=Path, default=RAW_DIR)
	parser.add_argument("--output", type=Path, default=PROCESSED_DIR)
	args = parser.parse_args()

	products = parse_categories(args.input, args.output)
	return 0 if products else 1


if __name__ == "__main__":
	raise SystemExit(main())
