"""Crawl danh muc CellphoneS bang trinh duyet de xu ly nut Xem them."""

from __future__ import annotations

import logging
import os
import random
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import Page, TimeoutError as PlaywrightTimeoutError, sync_playwright


logger = logging.getLogger("cellphones_crawler")
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/127.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
]


PRODUCT_SELECTORS = ".product-item, .product-list-item, .product-info, .product-card"
LOAD_MORE_SELECTORS = (
    "a.button__show-more-product, "
    ".cps-block-content_btn-showmore a, "
    "button:has-text('Xem thêm'), "
    "button:has-text('Xem them'), "
    "a:has-text('Xem thêm'), "
    "a:has-text('Xem them')"
)


def _product_count(page: Page) -> int:
    return page.locator(PRODUCT_SELECTORS).count()


def _visible_load_more(page: Page):
    load_more = page.locator(LOAD_MORE_SELECTORS)
    for index in range(load_more.count()):
        candidate = load_more.nth(index)
        if candidate.is_visible() and candidate.is_enabled():
            return candidate
    return None


def crawl_html(
    url: str,
    output_dir: Path,
    timeout: int = 30,
    filename_stem: str | None = None,
    max_clicks: int = 100,
    delay_ms: int = 1000,
    max_retries: int = 3,
) -> Path:
    """Mo trang danh muc, click Xem them den khi het san pham va luu HTML."""
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(
            locale="vi-VN",
            user_agent=os.getenv("USER_AGENT", random.choice(USER_AGENTS)),
        )
        for attempt in range(max_retries + 1):
            try:
                logger.info("Fetching %s (attempt %s/%s)", url, attempt + 1, max_retries + 1)
                page.goto(url, wait_until="domcontentloaded", timeout=timeout * 1000)
                break
            except Exception as error:
                if attempt >= max_retries:
                    browser.close()
                    logger.error("Failed to fetch %s after retries: %s", url, error)
                    raise
                logger.warning("Navigation failed for %s: %s; retrying", url, error)
                page.wait_for_timeout(min(5000, delay_ms * (2 ** attempt)))
        page.wait_for_timeout(delay_ms)

        previous_count = _product_count(page)
        for _ in range(max_clicks):
            load_more = _visible_load_more(page)
            if load_more is None:
                break
            try:
                load_more.click(timeout=3000)
                page.locator(PRODUCT_SELECTORS).nth(previous_count).wait_for(
                    state="attached",
                    timeout=max(5000, delay_ms * 3),
                )
            except PlaywrightTimeoutError:
                break
            current_count = _product_count(page)
            if current_count <= previous_count:
                break
            previous_count = current_count

        slug = filename_stem or urlparse(url).path.strip("/").replace("/", "_") or "homepage"
        output_path = output_dir / f"{slug}.html"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(page.content(), encoding="utf-8")
        logger.info("Saved raw HTML: %s (%s products)", output_path, previous_count)
        browser.close()
    return output_path


def enrich_products(products: list[dict], delay_ms: int = 1000, max_products: int | None = None) -> None:
    """Mo trang chi tiet de lay SKU, ton kho, rating va cau hinh san pham."""
    from src.product_detail_crawler import crawl_product_details

    crawl_product_details(products, delay_ms=delay_ms, max_products=max_products)


def awaitable_count(locator) -> int:
    """Lay so luong locator dang hien thi ma khong lam crawler dung khi thieu nut."""
    try:
        return locator.count()
    except Exception:
        return 0
