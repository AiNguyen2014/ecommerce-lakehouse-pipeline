"""Parse listing cards and product JSON-LD for Thuan Computer."""
from __future__ import annotations

import json
import re
from html import unescape
from pathlib import Path
from urllib.parse import urldefrag, urljoin, urlparse, parse_qsl, urlencode, urlunparse

from bs4 import BeautifulSoup
from config.categories import BASE_URL
from .mapper import map_product
from .writer import write_batch

LISTING_SELECTOR = ".products .product-small.product"
CURRENT_LISTING_SELECTOR = "article.at"
NAME_SELECTOR = ".product-title a"
PRICE_SELECTOR = ".price ins .amount, .price > .amount"
OLD_PRICE_SELECTOR = ".price del .amount"
NEXT_SELECTOR = "a.next.page-number"
# Keep technical attributes separate from the marketing description.  The
# Thuan Computer theme sometimes renders a specification table inside
# ``#tab-description``; treating that table as specifications caused the
# description field to contain the specification payload.
SPEC_SELECTOR = ".woocommerce-product-attributes tr, .pd-table tr, #tab-description table tr"
DESCRIPTION_SELECTORS = (
    "#pdDesc",
    "#tab-description .description-content",
    "#tab-description .product-description",
    "#tab-description",
)
DESCRIPTION_EXCLUDE_SELECTORS = (
    ".woocommerce-product-attributes",
    ".shop_attributes",
    ".product-attributes",
    ".pd-table",
    "table",
)


def description_text(soup):
    for selector in DESCRIPTION_SELECTORS:
        node = soup.select_one(selector)
        if not node:
            continue
        copy = BeautifulSoup(str(node), "html.parser")
        for excluded in DESCRIPTION_EXCLUDE_SELECTORS:
            for child in copy.select(excluded):
                child.decompose()
        value = copy.get_text(" ", strip=True)
        if value:
            return re.sub(r"\s+", " ", unescape(value)).strip()
    return None


def looks_like_specification_dump(value):
    """True when a free-text value is really a list of technical attributes."""
    if not isinstance(value, str):
        return False
    labels = ("bộ xử lý:", "card đồ họa:", "ram:", "ổ cứng:", "màn hình:",
              "wifi:", "wi-fi:", "pin:", "trọng lượng:", "công suất:")
    return sum(label in value.casefold() for label in labels) >= 2


def text(node):
    return node.get_text(" ", strip=True) if node else ""


def money(value):
    """Parse a VND amount; contact prices and ranges are unknown."""
    if isinstance(value, (int, float)):
        return value
    value = str(value or "").strip()
    if re.search(r"\d\s*[-–]\s*\d", value):
        return None
    match = re.search(r"\d[\d.,]*", value)
    return int(re.sub(r"\D", "", match.group())) if match else None


def number(value):
    try:
        result = float(str(value).replace(",", "."))
        return int(result) if result.is_integer() else result
    except (TypeError, ValueError):
        return None


def normalize_url(href, base_url=BASE_URL):
    """Only return HTTPS URLs belonging to this retailer."""
    if not href or str(href).startswith(("#", "javascript:", "mailto:", "tel:")):
        return None
    try:
        url = urldefrag(urljoin(base_url, str(href)))[0]
        parsed = urlparse(url)
        port = parsed.port
    except ValueError:
        return None
    if (parsed.scheme != "https" or parsed.username or parsed.password
            or parsed.hostname not in {urlparse(BASE_URL).hostname,
                                       urlparse(BASE_URL).hostname.removeprefix("www.")}
            or port not in (None, 443)):
        return None
    return url


def visible_node(soup, selector):
    for node in soup.select(selector):
        if "display:none" not in node.get("style", "").replace(" ", "").lower():
            return node
    return None


def parse_listing(html, category, page_url=BASE_URL):
    soup = BeautifulSoup(html, "html.parser")
    products = {}
    cards = soup.select(LISTING_SELECTOR)
    if not cards:
        cards = soup.select(CURRENT_LISTING_SELECTOR)
        current = True
    else:
        current = False
    for card in cards:
        if current:
            anchor = card.select_one("a[href]")
            name_node = card.select_one("h3 a, .product-title a")
            name = text(name_node) or text(anchor)
            price_node = visible_node(card, PRICE_SELECTOR) or card.select_one(".pp b")
            old_price_node = visible_node(card, OLD_PRICE_SELECTOR) or card.select_one(".pp del")
        else:
            name_node = card.select_one(NAME_SELECTOR)
            anchor = name_node if name_node and name_node.name == "a" else (name_node.find_parent("a") if name_node else None)
            if not anchor:
                anchor = card.select_one("a[href]")
            name = text(name_node)
            price_node = visible_node(card, PRICE_SELECTOR) or card.select_one(".pp b")
            old_price_node = visible_node(card, OLD_PRICE_SELECTOR) or card.select_one(".pp del")
        url = normalize_url(anchor.get("href") if anchor else None, page_url)
        if not url or not name:
            continue
        image = card.select_one("img")
        image_src = None
        if image:
            image_src = image.get("data-src") or image.get("data-lazy-src") or image.get("src")
            if not image_src and image.get("srcset"):
                image_src = image.get("srcset").split(",")[-1].strip().split(" ")[0]
        sku_node = card.select_one("[data-sku]")
        id_node = card.select_one("[data-product_id], .js-p-compare[data-id], [data-pid]")
        product_id = (id_node.get("data-product_id") or id_node.get("data-id") or
                      id_node.get("data-pid")) if id_node else None
        for cls in card.get("class", []):
            if not product_id and re.fullmatch(r"post-\d+", cls):
                product_id = cls[5:]
        products[url] = {
            "category": category, "name": name, "product_url": url,
            "price": money(text(price_node)), "original_price": money(text(old_price_node)),
            "sku": sku_node.get("data-sku") if sku_node else None,
            "product_id": product_id, "image_url": urljoin(page_url, image_src) if image_src else None,
        }
    return list(products.values())


def next_page(html, page_url):
    soup = BeautifulSoup(html, "html.parser")
    candidates = soup.select(NEXT_SELECTOR)
    for anchor in candidates:
        return normalize_url(anchor.get("href") or anchor.get("value"), page_url)
    return None


def catalog_url(url):
    if url is None:
        return None
    parsed = urlparse(url)
    query = dict(parse_qsl(parsed.query))
    # Avoid the default price ranking's shifting equal-price page boundaries.
    query['orderby'] = 'date'
    return urlunparse(parsed._replace(query=urlencode(query)))


def verify_catalog_page(html, number):
    soup = BeautifulSoup(html, 'html.parser')
    current = soup.select_one('.woocommerce-pagination .current')
    if current is not None and text(current) == str(number):
        return
    if number == 1 and not soup.select_one('.woocommerce-pagination'):
        return
    raise ValueError(f'Listing current page does not match requested page {number}')


def parse_html(html_path: Path, category: str, page_url=BASE_URL):
    return parse_listing(Path(html_path).read_text(encoding="utf-8"), category, page_url)


def _objects(value):
    if isinstance(value, list):
        for item in value:
            yield from _objects(item)
    elif isinstance(value, dict):
        yield value
        if "@graph" in value:
            yield from _objects(value["@graph"])


def parse_product_detail(html, product):
    """Enrich a listing; missing detail values never erase listing values."""
    result = dict(product)
    soup = BeautifulSoup(html, "html.parser")
    objects = []
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            objects.extend(_objects(json.loads(script.get_text())))
        except (ValueError, TypeError):
            continue
    candidates = [obj for obj in objects if "Product" in (
        obj.get("@type") if isinstance(obj.get("@type"), list) else [obj.get("@type")])]
    matching = [obj for obj in candidates
                if normalize_url(obj.get("url") or obj.get("@id"), result["product_url"])
                == result["product_url"]]
    data = (matching or candidates or [{}])[0]
    heading = soup.select_one("h1")
    if not heading and not data.get("name"):
        raise ValueError("Product detail has no product name")
    result["name"] = text(heading) or data.get("name") or result.get("name")
    for field in ("sku", "productID"):
        if data.get(field) not in (None, ""):
            result["sku" if field == "sku" else "product_id"] = str(data[field])
    brand = data.get("brand")
    brand = brand.get("name") if isinstance(brand, dict) else brand
    # Phuc Anh's JSON-LD labels its retailer as brand; that is not the manufacturer.
    if isinstance(brand, str) and brand.lower().replace(" ", "") not in {"phucanh", "hoanghamobile", "thuancomputer"}:
        result["brand"] = brand
    if data.get("description"):
        json_description = unescape(BeautifulSoup(data["description"], "html.parser").get_text(" ", strip=True))
        if not looks_like_specification_dump(json_description):
            result["description"] = json_description
    # The current theme exposes the product description as ``#pdDesc`` and
    # technical attributes in ``.pd-table``/``.pd-spec`` rather than the
    # legacy WooCommerce tab selectors.
    # Prefer the rendered description tab after removing specification tables.
    # Some pages expose the specifications table as JSON-LD ``description``.
    rendered_description = description_text(soup)
    if rendered_description:
        result["description"] = rendered_description
    image = data.get("image")
    if isinstance(image, list):
        image = image[0] if image else None
    if isinstance(image, dict):
        image = image.get("url")
    if image:
        result["image_url"] = urljoin(result["product_url"], image)
    offers = data.get("offers") or {}
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    price = number(offers.get("price"))
    if price is not None:
        result["price"] = price
    prices = offers.get("priceSpecification") or []
    if isinstance(prices, dict):
        prices = [prices]
    for spec in prices:
        if str(spec.get("priceType", "")).endswith("ListPrice"):
            result["original_price"] = number(spec.get("price"))
    result["is_pre_order"] = str(offers.get("availability", "")).split("/")[-1] in {"PreOrder", "PreSale"}
    rating = data.get("aggregateRating") or {}
    for field, value in (
        ("rating", rating.get("ratingValue")),
        ("review_count", rating.get("reviewCount", rating.get("ratingCount"))),
    ):
        parsed = number(value)
        if parsed is not None:
            result[field] = parsed
    specs = {}
    for row in soup.select(SPEC_SELECTOR):
        cells = row.find_all(["td", "th"], recursive=False)
        if len(cells) == 2:
            key, value = text(cells[0]), text(cells[1]).lstrip(": ")
            if key and value and key not in {"Thông số", "Thông số kỹ thuật"}:
                specs[key] = value
    for row in soup.select(
        ".product-short-description li, .p-attribute-summary li, "
        ".pd-spec li"
    ):
        key_node, value_node = row.select_one("span"), row.select_one("b")
        if key_node and value_node:
            key, value = text(key_node), text(value_node)
        else:
            key, sep, value = text(row).partition(":")
            if not sep:
                continue
        if key.strip() and value.strip():
            specs.setdefault(key.strip(), value.strip())
    if specs:
        result["specifications"] = specs
    for key, value in specs.items():
        if any(word in key.lower() for word in ["thương hiệu", "hãng sản xuất", "nhà sản xuất"]):
            result["brand"] = value
    old, current = result.get("original_price"), result.get("price")
    if old and current is not None and old >= current:
        result["discount_percent"] = round((old - current) / old * 100, 1)
    return result


def export_products(products, output_dir):
    return write_batch([map_product(product) for product in products], output_dir)
