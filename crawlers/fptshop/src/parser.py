"""Logic parse HTML thanh JSON/CSV."""

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup

from common.category_aliases import canonical_category
from .mapper import map_product
from .writer import write_batch

logger = logging.getLogger("fptshop_crawler")

SPEC_KEY_BLOCKLIST = {
    "giỏ hàng",
    "danh mục",
    "nổi bật",
    "giá tăng dần",
    "giá giảm dần",
    "trả góp 0%",
    "mua ngay",
    "xem thêm",
    "thêm vào giỏ hàng",
    "menu",
    "search",
    "địa chỉ cửa hàng",
    "hệ thống cửa hàng",
    "tìm cửa hàng",
    "đánh giá",
    "bình luận",
    "thông tin liên hệ",
    "đăng nhập",
    "đăng ký",
    "footer",
    "header",
    "copyright",
}


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        text = re.sub(r"\s+", " ", value).strip()
        return text or None
    if isinstance(value, (int, float)):
        return str(value)
    return str(value).strip() or None


def _parse_price(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        cleaned = re.sub(r"[^0-9,\.\-]", "", value.replace(".", "").replace(",", "."))
        if cleaned in {"", "-", "."}:
            return None
        try:
            return float(cleaned)
        except ValueError:
            return None
    return None


def _parse_rating(value: Any) -> float | None:
    """Parse a star-rating magnitude while preserving the decimal point.

    _parse_price eats '.' as a thousands separator ("4.9" -> 49), which is
    right for VND prices but corrupts scores. No range clamping: the value is
    kept as-extracted and the Silver DQ layer flags out-of-scale values.
    """
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    match = re.search(r"\d+(?:[.,]\d+)?", str(value))
    if not match:
        return None
    try:
        return float(match.group(0).replace(",", "."))
    except ValueError:
        return None


def _find_first_key(data: Any, keys: set[str]) -> Any:
    if isinstance(data, dict):
        for key in keys:
            if key in data:
                return data[key]
        for value in data.values():
            found = _find_first_key(value, keys)
            if found is not None:
                return found
    elif isinstance(data, list):
        for item in data:
            found = _find_first_key(item, keys)
            if found is not None:
                return found
    return None


def _normalize_specs(raw_specs: Any) -> dict[str, Any]:
    specifications: dict[str, Any] = {}

    def add_from_value(value: Any) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                if isinstance(child, dict):
                    add_from_value(child)
                elif isinstance(child, list):
                    add_from_value(child)
                else:
                    key_name = str(key).strip()
                    if key_name and child is not None:
                        specifications[key_name] = child
        elif isinstance(value, list):
            for item in value:
                add_from_value(item)
        elif isinstance(value, tuple):
            for item in value:
                add_from_value(item)

    if isinstance(raw_specs, dict):
        add_from_value(raw_specs)
    elif isinstance(raw_specs, list):
        for item in raw_specs:
            add_from_value(item)

    if isinstance(raw_specs, list):
        for item in raw_specs:
            if isinstance(item, dict):
                label = item.get("name") or item.get("label") or item.get("title") or item.get("key")
                value = item.get("value") or item.get("content") or item.get("text") or item.get("description")
                if label and value is not None:
                    specifications[str(label).strip()] = str(value).strip()

    return {k: v for k, v in specifications.items() if v is not None and str(v).strip() not in {"", "None"}}


def _extract_json_ld_objects(soup: BeautifulSoup) -> list[dict[str, Any]]:
    objects: list[dict[str, Any]] = []
    for script in soup.find_all("script", type=True):
        script_type = script.get("type", "").lower()
        if "ld+json" not in script_type and "application/json" not in script_type:
            continue
        text = script.string or script.get_text(" ")
        if not text:
            continue
        try:
            json_data = json.loads(text)
        except json.JSONDecodeError:
            continue
        if isinstance(json_data, list):
            objects.extend([item for item in json_data if isinstance(item, dict)])
        elif isinstance(json_data, dict):
            objects.append(json_data)
    return objects


def _extract_nested_specifications(data: Any) -> dict[str, Any]:
    if isinstance(data, dict):
        for key in ["specifications", "technicalSpecifications", "technical_specifications", "attributes", "attributeGroups", "specs", "productSpecs", "properties"]:
            if key in data:
                result = _normalize_specs(data[key])
                if result:
                    return result
        for value in data.values():
            found = _extract_nested_specifications(value)
            if found:
                return found
    elif isinstance(data, list):
        for item in data:
            found = _extract_nested_specifications(item)
            if found:
                return found
    return {}


def _is_likely_spec_key(key: str | None) -> bool:
    if not key:
        return False
    normalized = key.lower().strip()
    if not normalized or len(normalized) > 100:
        return False
    if normalized in SPEC_KEY_BLOCKLIST:
        return False
    if any(token in normalized for token in [
        "giỏ hàng", "danh mục", "nổi bật", "trả góp", "bán chậm", "mua ngay",
        "cửa hàng", "địa chỉ", "đánh giá", "bình luận", "liên hệ", "đăng nhập",
        "đăng ký", "copyright", "footer", "header", "hotline",
    ]):
        return False
    if len(normalized) < 2:
        return False
    return True


def _is_likely_spec_value(value: str | None) -> bool:
    if not value:
        return False
    normalized = re.sub(r"\s+", " ", value).strip().lower()
    if len(normalized) > 240:
        return False
    blocked = ("thiết lập lại", "áp dụng", "hệ thống fpt shop", "tải ứng dụng",
               "về chúng tôi", "chính sách", "tổng đài miễn phí", "thêm vào so sánh",
               "còn 00 ngày", "giảm ngay")
    return not any(token in normalized for token in blocked)


def _extract_html_specifications(soup: BeautifulSoup, category: str = "") -> dict[str, Any]:
    specs: dict[str, Any] = {}
    selectors = [
        ".product-specifications table tr",
        ".product-specs table tr",
        ".technical-specifications table tr",
        ".specification-list li",
        "table tr",
        ".spec-table tr",
        ".parameter tr",
        ".tech-info tr",
        ".product-spec tr",
        ".tech-spec tr",
        ".info-table tr",
        ".spec-item",
        ".spec-list li",
        ".specs-list li",
        "dl",
    ]

    for selector in selectors:
        for row in soup.select(selector):
            if row.name == "dl":
                dts = row.find_all("dt")
                dds = row.find_all("dd")
                for dt, dd in zip(dts, dds):
                    key = _clean_text(dt.get_text(" ", strip=True))
                    value = _clean_text(dd.get_text(" ", strip=True))
                    if key and value and _is_likely_spec_key(key) and _is_likely_spec_value(value):
                        specs[key] = value
                continue

            cells = row.find_all(["td", "th", "span", "div", "li", "dt", "dd", "label"])
            if len(cells) >= 2:
                key = _clean_text(cells[0].get_text(" ", strip=True))
                value = _clean_text(cells[-1].get_text(" ", strip=True))
                if key and value and _is_likely_spec_key(key) and _is_likely_spec_value(value):
                    specs[key] = value
                continue

            key = row.get("data-name") or row.get("data-key") or row.get("data-label")
            value = row.get("data-value") or row.get("data-content")
            if key and value and _is_likely_spec_key(str(key)) and _is_likely_spec_value(str(value)):
                specs[str(key)] = str(value)

    for label in soup.find_all(attrs={"class": re.compile(r"spec|parameter|tech|detail|attr|info", re.I)}):
        key = _clean_text(label.get_text(" ", strip=True))
        if not key or not _is_likely_spec_key(key):
            continue
        parent = label.parent
        if parent is None:
            continue
        value = _clean_text(parent.get_text(" ", strip=True))
        if key and value and key not in specs and _is_likely_spec_value(value):
            specs[key] = value

    for key, value in list(specs.items()):
        if key.lower().strip() in SPEC_KEY_BLOCKLIST:
            del specs[key]

    if not specs:
        text_blocks = soup.find_all(string=re.compile(r"(CPU|RAM|Bộ nhớ|Màn hình|Pin|Camera|Cổng kết nối|Bảo hành|Dung lượng|Kích thước)", re.I))
        for text in text_blocks:
            parent = text.parent
            if parent is None:
                continue
            pair = parent.get_text(" ", strip=True)
            if not pair or len(pair) > 200:
                continue
            if "" not in pair:
                continue
            if any(fragment in pair.lower() for fragment in ["giỏ hàng", "danh mục", "nổi bật"]):
                continue
            parts = pair.split(":", 1)
            if len(parts) == 2:
                key = _clean_text(parts[0])
                value = _clean_text(parts[1])
                if key and value and _is_likely_spec_key(key) and _is_likely_spec_value(value):
                    specs[key] = value

    return specs


def _get_category_selectors(category: str) -> dict[str, list[str]]:
    common = {
        "product_name": [
            "h1",
            ".product-name",
            ".product-title",
            ".title",
            "[data-product-name]",
            "meta[property='og:title']",
        ],
        "brand": [
            "[itemprop='brand']",
            ".brand",
            "meta[property='article:author']",
            "[data-brand]",
        ],
        "sku": [
            "[itemprop='sku']",
            ".sku",
            ".product-sku",
            ".code",
            "[data-sku]",
        ],
        "price": [
            "meta[property='product:price:amount']",
            "[itemprop='price']",
            ".price",
            ".product-price",
            ".current-price",
            "[data-price]",
            ".price-box",
            "[data-product-price]",
        ],
        "old_price": [
            ".old-price",
            ".price-old",
            ".product-old-price",
            "[data-price-old]",
        ],
        "rating": [
            "meta[itemprop='ratingValue']",
            ".rating-value",
            "[data-rating]",
        ],
        "review_count": [
            "meta[itemprop='reviewCount']",
            ".review-count",
            "[data-review-count]",
        ],
        "description": [
            "meta[name='description']",
            "meta[property='og:description']",
            "[itemprop='description']",
            ".description",
            ".product-description",
            ".short-description",
        ],
        "warranty": [
            ".warranty",
            ".bao-hanh",
            ".guarantee",
            "[data-warranty]",
        ],
    }

    if category in {"mobile_devices", "laptops", "desktop_computers"}:
        common["specifications"] = [
            "table tr",
            ".spec-table tr",
            ".parameter tr",
            ".tech-info tr",
            ".product-spec tr",
            "dl",
            ".spec-item",
        ]
    else:
        common["specifications"] = [
            "table tr",
            ".spec-table tr",
            ".parameter tr",
            ".tech-info tr",
            ".product-spec tr",
            "dl",
            ".spec-item",
            ".specs-list li",
        ]
    return common


def _selector_text(soup: BeautifulSoup, selectors: list[str], attr: str | None = None) -> Any:
    for selector in selectors:
        element = soup.select_one(selector)
        if not element:
            continue
        if attr and element.has_attr(attr):
            return element.get(attr)
        if element.name == "meta":
            content = element.get("content")
            if content:
                return content
        value = _clean_text(element.get_text(" ", strip=True))
        if value:
            return value
    return None


def _extract_product_images(soup: BeautifulSoup) -> list[str]:
    """Return product-gallery images, excluding site banners and navigation art."""
    images: list[str] = []
    candidates = soup.select("img[alt='https://fptshop.com.vn/']")
    if not candidates:
        candidates = soup.select("img[srcset], img[data-nimg='1']")
    for img in candidates:
        raw = img.get("src") or img.get("data-src") or img.get("data-original")
        srcset = img.get("srcset")
        if srcset:
            # Prefer the highest-resolution candidate (usually the final 2x URL).
            raw = srcset.split(",")[-1].strip().rsplit(" ", 1)[0]
        if not raw or raw.startswith("data:"):
            continue
        low = raw.casefold()
        if any(marker in low for marker in ("banner", "logo", "icon", "placeholder")):
            continue
        if raw not in images:
            images.append(raw)
    return images


def parse_product_detail_page(html: str, product_url: str, category: str) -> dict[str, Any] | None:
    """Parse html chi tiet san pham thanh mot dict co cau truc."""
    soup = BeautifulSoup(html, "html.parser")
    structured_objects = _extract_json_ld_objects(soup)

    product_data: dict[str, Any] = {
        "product_name": None,
        "product_url": product_url,
        "category": canonical_category(category),
        "categories": [canonical_category(category)],
        "brand": None,
        "sku": None,
        "price": None,
        "original_price": None,
        "discount": None,
        "availability": None,
        "rating": None,
        "review_count": None,
        "description": None,
        "images": [],
        "warranty": None,
        "specifications": {},
        "crawled_at": datetime.now(timezone.utc).isoformat(),
    }

    product_name = None
    if structured_objects:
        for item in structured_objects:
            if isinstance(item, dict):
                item_type = item.get("@type")
                if isinstance(item_type, list):
                    item_type = item_type[0] if item_type else ""
                if item_type == "Product" or "Product" in str(item_type):
                    product_name = item.get("name") or product_name
                    product_data["brand"] = item.get("brand", {}).get("name") if isinstance(item.get("brand"), dict) else item.get("brand")
                    product_data["sku"] = item.get("sku") or item.get("mpn") or item.get("productID")
                    offers = item.get("offers")
                    if isinstance(offers, dict):
                        product_data["price"] = _parse_price(offers.get("price"))
                        product_data["availability"] = offers.get("availability")
                    product_data["description"] = item.get("description")
                    images = item.get("image")
                    if isinstance(images, list):
                        product_data["images"] = images
                    elif isinstance(images, str):
                        product_data["images"] = [images]
                    aggregate_rating = item.get("aggregateRating")
                    if isinstance(aggregate_rating, dict):
                        product_data["rating"] = aggregate_rating.get("ratingValue")
                        product_data["review_count"] = aggregate_rating.get("reviewCount")
                    break

    selectors = _get_category_selectors(category)
    meta_title = soup.select_one("meta[property='og:title']") or soup.select_one("meta[name='twitter:title']")
    if not product_name and meta_title:
        product_name = meta_title.get("content")
    if not product_name:
        product_name = _selector_text(soup, selectors["product_name"])
    product_data["product_name"] = _clean_text(product_name)

    if product_data["brand"] is None:
        product_data["brand"] = _clean_text(_selector_text(soup, selectors["brand"]))

    if product_data["sku"] is None:
        product_data["sku"] = _clean_text(_selector_text(soup, selectors["sku"]))

    if product_data["price"] is None:
        price_value = _selector_text(soup, selectors["price"])
        product_data["price"] = _parse_price(price_value)

    if product_data["original_price"] is None:
        old_price_value = _selector_text(soup, selectors["old_price"])
        product_data["original_price"] = _parse_price(old_price_value)

    if product_data["discount"] is None and product_data["price"] is not None and product_data["original_price"] is not None:
        if product_data["original_price"] > 0:
            product_data["discount"] = round(((product_data["original_price"] - product_data["price"]) / product_data["original_price"]) * 100, 2)

    if product_data["availability"] is None:
        stock_el = soup.select_one(".stock, .availability, .status, [data-status]")
        product_data["availability"] = _clean_text(stock_el.get_text(" ", strip=True) if stock_el else None)

    if product_data["rating"] is None:
        raw_rating = _selector_text(soup, selectors["rating"])
        if raw_rating is not None:
            product_data["rating"] = _parse_rating(raw_rating)

    if product_data["review_count"] is None:
        raw_reviews = _selector_text(soup, selectors["review_count"])
        if raw_reviews is not None:
            product_data["review_count"] = int(float(raw_reviews)) if str(raw_reviews).replace(".", "", 1).isdigit() else _clean_text(raw_reviews)

    if product_data["description"] is None:
        product_data["description"] = _clean_text(_selector_text(soup, selectors["description"]))

    # The page contains banner images before the product gallery. Prefer the
    # current product image marker used by FPT's Next.js gallery and never let
    # a banner become image_url.
    images = _extract_product_images(soup)
    if images:
        product_data["images"] = images[:20]

    product_data["warranty"] = _clean_text(_selector_text(soup, selectors["warranty"]))

    product_data["specifications"] = _extract_html_specifications(soup, category)
    if not product_data["specifications"]:
        for item in structured_objects:
            if isinstance(item, dict):
                specs = _extract_nested_specifications(item)
                if specs:
                    product_data["specifications"] = specs
                    break

    if product_data["product_name"] is None:
        logger.warning("No product_name extracted for %s", product_url)

    result = {key: value for key, value in product_data.items() if value not in (None, "") or key in {"specifications", "categories"}}
    if "categories" not in result:
        result["categories"] = [category]
    if result.get("category") is None:
        result["category"] = category
    return result


def write_processed_data(products: list[dict[str, Any]], output_dir: Path | str) -> tuple[Path, Path]:
    """Map parsed products and write one standardized JSONL/CSV batch."""
    mapped = [map_product(product) for product in products]
    json_path, csv_path, _ = write_batch(mapped, output_dir)
    logger.info("Processed data saved to %s and %s", json_path, csv_path)
    return json_path, csv_path
