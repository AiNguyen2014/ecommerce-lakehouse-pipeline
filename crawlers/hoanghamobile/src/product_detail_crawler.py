"""Download and retain Hoang Ha Mobile product detail pages."""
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
    return parse_product_detail(path.read_text(encoding="utf-8"), product)


def crawl_product_details(products, raw_dir, session, parse_only=False, **options):
    return [crawl_product_detail(product, raw_dir, session, parse_only=parse_only, **options)
            for product in products]
