"""Logic crawl HTML tu website FPT Shop."""

import logging
import os
import re
import time
from html import unescape
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

from config.categories import CATEGORIES

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env", override=False)

logger = logging.getLogger("fptshop_crawler")


def _browser_load_more_enabled() -> bool:
    return os.getenv("USE_BROWSER_LOAD_MORE", "1").strip().lower() in {"1", "true", "yes"}


def _read_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        return default


def build_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": os.getenv(
                "USER_AGENT",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36",
            ),
            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        }
    )
    return session


def fetch_html(
    url: str,
    timeout: int | None = None,
    max_retries: int | None = None,
    session: requests.Session | None = None,
    raise_on_not_found: bool = False,
) -> str:
    """Tai HTML tu URL voi retry + timeout."""
    timeout = timeout or _read_int("REQUEST_TIMEOUT", 30)
    max_retries = max_retries if max_retries is not None else _read_int("MAX_RETRIES", 3)
    if session is None:
        session = build_session()

    last_error: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            response = session.get(url, timeout=timeout)
            if response.status_code in (404, 410):
                # 410 Gone is a permanent delist; never retry it.
                if raise_on_not_found:
                    response.raise_for_status()
                logger.warning("Product/page not found: %s", url)
                return ""
            response.raise_for_status()
            response.encoding = response.encoding or response.apparent_encoding or "utf-8"
            return response.text
        except requests.RequestException as exc:
            if exc.response is not None and exc.response.status_code in (404, 410):
                raise
            last_error = exc
            if attempt < max_retries:
                delay = _read_int("REQUEST_DELAY_SECONDS", 1) * (attempt + 1)
                logger.warning(
                    "Request failed (attempt %s/%s): %s. Retry in %ss",
                    attempt + 1,
                    max_retries + 1,
                    url,
                    delay,
                )
                time.sleep(delay)
                continue

    if last_error is not None:
        logger.error("Failed to fetch %s after retries: %s", url, last_error)
    raise last_error


def save_raw_html(html: str, output_path: Path) -> None:
    """Luu HTML thô vao dia chi chi dinh."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(html, encoding="utf-8")


def safe_slug(value: str, fallback: str = "item") -> str:
    value = re.sub(r"[^\w\-\s]+", "-", value, flags=re.UNICODE)
    value = re.sub(r"[-\s]+", "-", value).strip("-")
    return value[:80] if value else fallback


def normalize_url(base_url: str, href: str) -> str | None:
    if not href or href.startswith("javascript:"):
        return None
    href = unescape(href).replace("\\u0026", "&").replace("\\/", "/")
    # Embedded card JSON can contain HTML fragments (e.g. ``</span>``) after
    # the slug. Keep only the URL token before markup/whitespace delimiters.
    href = re.split(r"[<>'\"\s]", href, maxsplit=1)[0]
    href = href.rstrip("\\").split("#", 1)[0].strip()
    if not href:
        return None
    normalized = urljoin(base_url, href)
    parsed = urlparse(normalized)
    if parsed.netloc and parsed.netloc.lower().endswith("fptshop.com.vn"):
        return normalized
    if normalized.startswith("/"):
        return f"https://fptshop.com.vn{normalized}"
    return None


def is_product_url(url: str, category_url: str) -> bool:
    parsed = urlparse(url)
    path = parsed.path.lower()
    category_path = urlparse(category_url).path.lower().rstrip("/")
    blocked = (
        "/tim-kiem",
        "/search",
        "/checkout",
        "/gio-hang",
        "/login",
        "/dang-nhap",
        "/cart",
        "/ctkm",
        "/collection",
        "/banner",
        "/api",
    )
    if any(path.startswith(prefix) for prefix in blocked):
        return False
    if path.endswith(".html") or path.endswith(".png") or path.endswith(".jpg"):
        return False
    if category_path and path.startswith(category_path + "/"):
        return True
    if category_path and parsed.query and "page" in parsed.query.lower():
        return False
    return len(path.strip("/")) > 2 and "/" in path and not path.startswith("/")


def extract_product_links(html: str, base_url: str, category_url: str) -> list[str]:
    soup = BeautifulSoup(html, "html.parser")
    product_urls: list[str] = []
    seen: set[str] = set()

    # FPT Shop marks the primary product-card link with both title and aria-label.
    # Restricting extraction to those links avoids treating subcategory links as products.
    product_anchors = soup.select("a[title][aria-label][href]")
    anchors = product_anchors or soup.find_all("a", href=True)
    navigation_urls: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = normalize_url(base_url, anchor["href"])
        if href and is_product_url(href, category_url) and anchor not in product_anchors:
            navigation_urls.add(href)

    for anchor in anchors:
        href = normalize_url(base_url, anchor["href"])
        if not href:
            continue
        if not is_product_url(href, category_url):
            continue
        if href not in seen:
            seen.add(href)
            product_urls.append(href)

    for script in soup.find_all("script"):
        script_text = script.string or script.get_text(" ") or ""
        for match in re.findall(r"https?://fptshop\.com\.vn[^\"'\s>]+|/(?:[A-Za-z0-9_\-]+/)+[A-Za-z0-9_\-]+", script_text):
            normalized = normalize_url(base_url, match)
            if (
                normalized
                and is_product_url(normalized, category_url)
                and normalized not in navigation_urls
                and normalized not in seen
            ):
                seen.add(normalized)
                product_urls.append(normalized)

    return product_urls


def fetch_category_html_with_load_more(url: str) -> str | None:
    """Render a category and click FPT Shop's load-more button until exhausted."""
    try:
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright is not installed; using static category HTML: %s", url)
        return None

    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            page = browser.new_page(user_agent=os.getenv("USER_AGENT"))
            page.goto(url, wait_until="domcontentloaded", timeout=_read_int("REQUEST_TIMEOUT", 30) * 1000)
            previous_count = 0
            max_clicks = _read_int("MAX_LOAD_MORE_CLICKS", 30)

            for _ in range(max_clicks):
                current_count = page.locator("a[title][aria-label][href]").count()
                buttons = page.locator("button").filter(has_text=re.compile(r"xem thêm", re.IGNORECASE))
                visible_button = None
                for index in range(buttons.count()):
                    candidate = buttons.nth(index)
                    if candidate.is_visible():
                        visible_button = candidate
                        break
                if visible_button is None or (current_count <= previous_count and previous_count > 0):
                    break
                previous_count = current_count
                try:
                    visible_button.click(timeout=5000)
                    page.wait_for_timeout(1200)
                except PlaywrightTimeoutError:
                    break

            html = page.content()
            browser.close()
            logger.info("Rendered category with %s product-card links: %s", previous_count, url)
            return html
    except Exception as exc:
        logger.warning("Browser load-more failed for %s: %s", url, exc)
        return None


def extract_next_page_urls(html: str, category_url: str) -> list[str]:
    soup = BeautifulSoup(html, "html.parser")
    candidates: list[str] = []
    seen: set[str] = set()

    for link in soup.select("a[href], link[href]"):
        href = link.get("href")
        if not href:
            continue
        normalized = normalize_url(category_url, href)
        if not normalized:
            continue
        lower = normalized.lower()
        if "page" in lower or "trang" in lower or "p=" in lower or "?page" in lower:
            if normalized not in seen:
                seen.add(normalized)
                candidates.append(normalized)

    next_link = soup.select_one("link[rel='next'], a[rel='next']")
    if next_link:
        href = next_link.get("href")
        normalized = normalize_url(category_url, href)
        if normalized and normalized not in seen:
            candidates.append(normalized)
    return candidates


def crawl_category(
    category_name: str,
    category_url: str,
    *,
    max_products: int | None = None,
    max_pages: int | None = None,
    session: requests.Session | None = None,
    raw_dir: Path | None = None,
) -> list[str]:
    """Crawl category page va tim tat ca product URL tu danh muc."""
    max_pages = max_pages if max_pages is not None else _read_int("MAX_PAGES", 10)
    session = session or build_session()
    queue = [category_url]
    seen_pages: set[str] = set()
    product_urls: list[str] = []
    seen_products: set[str] = set()
    page_count = 0

    while queue:
        current_url = queue.pop(0)
        if current_url in seen_pages:
            continue
        seen_pages.add(current_url)
        page_count += 1

        if max_pages and page_count > max_pages:
            break

        logger.info("Crawling category page: %s", current_url)
        html = None
        if current_url == category_url and _browser_load_more_enabled():
            html = fetch_category_html_with_load_more(current_url)
        if not html:
            html = fetch_html(current_url, session=session)
        if not html:
            continue

        category_raw_dir = raw_dir or (PROJECT_ROOT / "data" / "raw")
        raw_path = category_raw_dir / category_name / f"page_{page_count}.html"
        save_raw_html(html, raw_path)

        for product_url in extract_product_links(html, current_url, category_url):
            if product_url in seen_products:
                continue
            seen_products.add(product_url)
            product_urls.append(product_url)
            if max_products and len(product_urls) >= max_products:
                logger.info("Reached max_products=%s for category=%s", max_products, category_name)
                return product_urls

        for next_page_url in extract_next_page_urls(html, category_url):
            if next_page_url not in seen_pages and next_page_url not in queue:
                queue.append(next_page_url)

        delay = _read_int("REQUEST_DELAY_SECONDS", 1)
        if delay > 0:
            time.sleep(delay)

    logger.info("Found %s product URLs in category %s", len(product_urls), category_name)
    return product_urls


def crawl_product_detail(
    product_url: str,
    category_name: str,
    *,
    session: requests.Session | None = None,
    raw_dir: Path | None = None,
) -> str:
    """Crawl chi tiet san pham, luu raw HTML va tra ve chuoi HTML."""
    session = session or build_session()
    html = fetch_html(product_url, session=session)
    if not html:
        return ""

    slug = safe_slug(product_url.rstrip("/").split("/")[-1] or category_name)
    category_raw_dir = raw_dir or (PROJECT_ROOT / "data" / "raw")
    output_path = category_raw_dir / category_name / f"product_{slug}.html"
    save_raw_html(html, output_path)
    logger.info("Saved product detail HTML for %s", product_url)
    return html
