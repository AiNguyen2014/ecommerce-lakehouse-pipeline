"""Crawl thong tin chi tiet san pham CellphoneS."""

from __future__ import annotations

from collections.abc import Iterable
import logging

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError, sync_playwright

from src.parser import parse_product_detail


logger = logging.getLogger("cellphones_crawler")


DEFAULT_TIMEOUT_MS = 30_000


def _detail_product(product_url: str) -> dict:
    return {
        "category": None,
        "sku": None,
        "name": "",
        "brand": None,
        "price": None,
        "original_price": None,
        "discount_percent": None,
        "stock_quantity": None,
        "rating": None,
        "image_url": None,
        "product_url": product_url,
        "is_pre_order": False,
        "category_names": [],
        "specifications": {},
    }


def crawl_product_detail(
    product: dict,
    delay_ms: int = 1000,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> dict:
    """Mo mot product_url va bo sung gia, SKU, rating va thong so ky thuat."""
    return crawl_product_details([product], delay_ms=delay_ms, timeout_ms=timeout_ms)[0]


def crawl_product_details(
    products: Iterable[dict],
    delay_ms: int = 1000,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
    max_products: int | None = None,
    max_retries: int = 3,
) -> list[dict]:
    """Crawl trang chi tiet cho danh sach san pham theo thu tu product_url."""
    targets = list(products)
    if max_products is not None:
        targets = targets[:max_products]

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(locale="vi-VN")
        for product in targets:
            product_url = product.get("product_url") or product.get("url")
            if not product_url:
                product["detail_error"] = "Missing product_url"
                continue
            for attempt in range(max_retries + 1):
                try:
                    page.goto(product_url, wait_until="domcontentloaded", timeout=timeout_ms)
                    page.wait_for_timeout(delay_ms)
                    parse_product_detail(page.content(), product)
                    break
                except Exception as error:
                    if attempt >= max_retries:
                        product["detail_error"] = str(error)
                        logger.error("Detail crawl failed for %s: %s", product_url, error)
                    else:
                        logger.warning("Detail crawl retry for %s: %s", product_url, error)
                        page.wait_for_timeout(min(5000, delay_ms * (2 ** attempt)))
        browser.close()
    return targets


if __name__ == "__main__":
    import argparse
    import json
    import sys

    sys.stdout.reconfigure(encoding="utf-8")

    cli = argparse.ArgumentParser(description="Crawl chi tiet mot san pham CellphoneS")
    cli.add_argument("product_url", help="URL trang chi tiet san pham")
    cli.add_argument("--delay-ms", type=int, default=1000)
    args = cli.parse_args()

    product = _detail_product(args.product_url)
    print(json.dumps(crawl_product_detail(product, delay_ms=args.delay_ms), ensure_ascii=False, indent=2))
