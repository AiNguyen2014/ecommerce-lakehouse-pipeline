"""Download and retain Phuc Anh product detail pages."""
from hashlib import sha256
from pathlib import Path

from .crawler import crawl_html
from .parser import parse_product_detail


def detail_path(product_url, raw_dir):
    return Path(raw_dir) / "details" / (sha256(product_url.encode("utf-8")).hexdigest() + ".html")


def crawl_product_detail(product, raw_dir, session, parse_only=False, **options):
    path = detail_path(product["product_url"], raw_dir)
    if not parse_only:
        crawl_html(product["product_url"], path, session, **options)
    enriched = parse_product_detail(path.read_text(encoding="utf-8"), product)
    # The category API can expose distinct variants with one shared detail URL.
    # Its variant identity and offer must not become the page's default variant.
    if product.get('product_id') not in (None, ''):
        if product.get('sku') and enriched.get('sku') and str(product['sku']) != str(enriched['sku']):
            # A shared URL describes another variant; retain the API facts only.
            enriched = dict(product)
        for field in ('product_id', 'sku', 'name', 'price', 'original_price'):
            if product.get(field) not in (None, ''):
                enriched[field] = product[field]
        old, current = enriched.get('original_price'), enriched.get('price')
        enriched['discount_percent'] = round((old - current) / old * 100, 1) if old and current is not None and old >= current else None
    return enriched


def crawl_product_details(products, raw_dir, session, parse_only=False, **options):
    return [crawl_product_detail(product, raw_dir, session, parse_only=parse_only, **options)
            for product in products]
