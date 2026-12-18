"""Parse HTML san pham va xuat JSON/CSV."""

from __future__ import annotations

import json
import re
from pathlib import Path
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from common.category_aliases import canonical_category
from .mapper import map_product
from .writer import write_batch


PRODUCT_SELECTORS = ".product-item, .product-list-item, .product-info, .product-card"
BASE_URL = "https://cellphones.com.vn"


def _text(node) -> str:
    return node.get_text(" ", strip=True) if node else ""


def _number(value: str) -> int | None:
    digits = re.sub(r"[^0-9]", "", value)
    return int(digits) if digits else None


def _product_template(category: str) -> dict:
    return {
        "category": canonical_category(category),
        "sku": None,
        "name": "",
        "brand": None,
        "price": None,
        "original_price": None,
        "discount_percent": None,
        "stock_quantity": None,
        "rating": None,
        "image_url": None,
        "product_url": "",
        "is_pre_order": False,
        "category_names": [canonical_category(category)],
        "specifications": {},
    }


def parse_html(html_path: Path) -> list[dict]:
    """Trich xuat metadata san pham tu HTML danh muc."""
    soup = BeautifulSoup(html_path.read_text(encoding="utf-8"), "html.parser")
    products = []
    seen_urls: set[str] = set()
    for item in soup.select(PRODUCT_SELECTORS):
        link_node = item.select_one("a.product__link[href], a[href]")
        name = _text(item.select_one(".product__name, .product-name, [class*='product-name'], h3[title], h3"))
        product_url = urljoin(BASE_URL, link_node.get("href", "")) if link_node else ""
        if name and product_url and product_url not in seen_urls:
            seen_urls.add(product_url)
            product = _product_template(html_path.stem)
            product.update(
                {
                    "name": name,
                    "price": _number(_text(item.select_one(".product__price--show, .price, .product-price, p.text-primary-600"))),
                    "original_price": _number(_text(item.select_one(".product__price--through, .price-old, p.line-through"))),
                    "discount_percent": _text(item.select_one(".product__price--percent-detail span, .discount, [style*='discount-badge'] span")) or None,
                    "image_url": (item.select_one("img.product__img, img").get("src") if item.select_one("img.product__img, img") else None),
                    "product_url": product_url,
                    "is_pre_order": "đặt trước" in item.get_text(" ", strip=True).lower(),
                }
            )
            products.append(product)
    return products


def parse_product_detail(html: str, product: dict) -> dict:
    """Bo sung JSON-LD va bang thong so tu trang chi tiet san pham."""
    soup = BeautifulSoup(html, "html.parser")
    for script in soup.select("script[type='application/ld+json']"):
        try:
            data = json.loads(script.string or script.get_text())
        except json.JSONDecodeError:
            continue
        candidates = data if isinstance(data, list) else [data]
        for item in candidates:
            if not isinstance(item, dict) or item.get("@type") != "Product":
                continue
            offers = item.get("offers") or {}
            rating = item.get("aggregateRating") or {}
            brand = item.get("brand")
            product.update(
                {
                    "sku": item.get("sku") or product["sku"],
                    "name": item.get("name") or product["name"],
                    "brand": brand.get("name") if isinstance(brand, dict) else brand,
                    "image_url": (item.get("image") or [product["image_url"]])[0] if isinstance(item.get("image"), list) else (item.get("image") or product["image_url"]),
                    "price": _number(str(offers.get("price", product["price"]))) if offers else product["price"],
                    "rating": float(rating["ratingValue"]) if rating.get("ratingValue") else product["rating"],
                }
            )
            break

    sku_node = soup.select_one(
        "meta[itemprop='sku'], .product-sku, [class*='product-code'], [class*='sku']"
    )
    sku_value = sku_node.get("content") if sku_node and sku_node.name == "meta" else _text(sku_node)
    if sku_value and not sku_value.startswith("laptop-"):
        product["sku"] = sku_value.replace("Mã sản phẩm:", "").strip()
    if not product["sku"] or (isinstance(product["sku"], str) and product["sku"].startswith("http")):
        sku_match = re.search(r"(?:Mã sản phẩm|SKU)\s*[:#]?\s*([A-Za-z0-9][A-Za-z0-9._/-]+)", soup.get_text(" ", strip=True), re.I)
        if sku_match:
            product["sku"] = sku_match.group(1)

    original_price_node = soup.select_one(
        ".product__price--through, .product-price-old, .price-old, [class*='price-through']"
    )
    discount_node = soup.select_one(
        ".product__price--percent-detail, .product-price-percent, [class*='price-percent']"
    )
    if original_price_node:
        product["original_price"] = _number(_text(original_price_node))
    if discount_node:
        product["discount_percent"] = _text(discount_node)

    stock_match = re.search(r"(?:còn|tồn kho)\s*[:]?\s*(\d+)\s*(?:sản phẩm|sp)?", soup.get_text(" ", strip=True), re.I)
    if stock_match:
        product["stock_quantity"] = int(stock_match.group(1))
    product["is_pre_order"] = product["is_pre_order"] or "đặt trước" in soup.get_text(" ", strip=True).lower()

    breadcrumbs = [_text(node) for node in soup.select(".breadcrumb a, .breadcrumbs a")]
    if breadcrumbs:
        product["category_names"] = breadcrumbs[:-1] or breadcrumbs
    product["category"] = canonical_category(product.get("category") or "")

    # CellphoneS renders the long-form product description in this editor.
    # Keep only readable text; linked images/HTML are intentionally excluded
    # from the canonical 22-field description.
    description_node = soup.select_one("#content-editor")
    if description_node:
        for node in description_node.select("script, style, svg, img"):
            node.decompose()
        description = _text(description_node)
        if description:
            product["description"] = description

    for table in soup.find_all("table"):
        for row in table.find_all("tr"):
            cells = row.find_all(["th", "td"])
            if len(cells) >= 2:
                key, value = _text(cells[0]), _text(cells[1])
                if key and value:
                    product["specifications"][key] = value

    detail_classes = {"technical-content", "specification-item", "parameter-item"}
    for row in soup.find_all(class_=lambda value: value and detail_classes.intersection(value if isinstance(value, list) else value.split())):
        key_node = row.find(class_=lambda value: value and any(name in (value if isinstance(value, list) else value.split()) for name in ("label", "name")))
        value_node = row.find(class_=lambda value: value and any(name in (value if isinstance(value, list) else value.split()) for name in ("value", "content")))
        key, value = _text(key_node), _text(value_node)
        if key and value and key != value:
            product["specifications"][key] = value
    return product


def export_products(products: list[dict], output_dir: Path, stem: str = "") -> tuple[Path, Path]:
    """Map and write one standardized JSONL/CSV batch."""
    mapped = [map_product(product) for product in products]
    json_path, csv_path, _ = write_batch(mapped, output_dir)
    return json_path, csv_path
