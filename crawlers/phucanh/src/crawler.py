"""Download Phuc Anh listing HTML with a reusable HTTP session."""
from __future__ import annotations

import logging
import json
import re
import time
import random
from pathlib import Path

import requests
from .parser import normalize_url, parse_listing, next_page
from .parser import parse_api_products
from config.categories import BASE_URL

logger = logging.getLogger("phucanh_crawler")


def build_session():
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
    })
    return session


def fetch_html(url, session, timeout=30, max_retries=3, delay=1.0):
    if not normalize_url(url):
        raise ValueError(f"URL outside retailer domain: {url}")
    for attempt in range(max_retries + 1):
        try:
            logger.info("Fetching %s (attempt %s)", url, attempt + 1)
            response = session.get(url, timeout=timeout, allow_redirects=False)
            # Validate each redirect before following it.
            for _ in range(5):
                if response.status_code not in (301, 302, 303, 307, 308):
                    break
                target = normalize_url(response.headers.get("Location"), response.url)
                if not target:
                    raise ValueError(f"Invalid redirect from {response.url}")
                response = session.get(target, timeout=timeout, allow_redirects=False)
            if response.is_redirect:
                raise ValueError("Too many redirects")
            response.raise_for_status()
            response.encoding = "utf-8"
            if delay:
                time.sleep(random.uniform(0.8, 1.2) * delay)
            return response.text
        except requests.RequestException as error:
            status = error.response.status_code if error.response is not None else None
            if attempt == max_retries or (status and status < 500 and status != 429):
                raise
            time.sleep(random.uniform(0.8, 1.2) * max(delay, 1) * 2 ** attempt)
    raise RuntimeError(f"Could not fetch {url}")


def crawl_html(url, output_path, session, **options):
    path = Path(output_path)
    html = fetch_html(url, session, **options)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(html, encoding="utf-8")
    return path


def crawl_category(category, url, raw_dir, session, max_pages=10,
                   max_products=0, parse_only=False, **options):
    """Follow actual next links; stop on repeated pages/products."""
    products = {}
    visited = set()
    for page in range(1, max_pages + 1):
        if url in visited:
            break
        visited.add(url)
        path = Path(raw_dir) / category / f"page-{page:04d}.html"
        if not parse_only:
            crawl_html(url, path, session, **options)
        html = path.read_text(encoding="utf-8")
        records = parse_listing(html, category, url)
        if not records:
            category_id = re.search(r"const\s+CATEGORY_ID\s*=\s*['\"](\d+)['\"]", html)
            if page == 1 and category_id:
                return crawl_api_category(category, category_id.group(1), raw_dir, session,
                                          max_pages, max_products, parse_only, **options)
            raise ValueError(f"No products found: {url}; check HTML/selectors")
        before = len(products)
        for product in records:
            products.setdefault(product["product_url"], product)
            if max_products and len(products) >= max_products:
                return list(products.values())
        if len(products) == before:
            break
        url = next_page(html, url)
        if not url:
            break
    return list(products.values())


def crawl_api_category(category, category_id, raw_dir, session, max_pages,
                       max_products, parse_only=False, **options):
    products = {}
    for page in range(1, max_pages + 1):
        url = (f"{BASE_URL}/ajax/get_json.php?action=product&action_type=product-list"
               f"&category={category_id}&type=&sort=order&show=30&page={page}")
        path = Path(raw_dir) / category / f"api-page-{page:04d}.json"
        if not parse_only:
            payload_text = fetch_html(url, session, **options)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(payload_text, encoding="utf-8")
        payload = json.loads(path.read_text(encoding="utf-8"))
        records = parse_api_products(payload, category)
        if not records:
            if not products:
                raise ValueError(f"No API products found for {category}")
            break
        before = len(products)
        for product in records:
            products.setdefault(product["product_url"], product)
            if max_products and len(products) >= max_products:
                return list(products.values())
        if len(products) == before or page * 30 >= int(payload.get("total", 0)):
            break
    return list(products.values())
