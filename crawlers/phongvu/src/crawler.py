"""Crawler implementation."""
import logging
import random
import time
from pathlib import Path

import requests
from dotenv import load_dotenv
import os


logger = logging.getLogger("phongvu_crawler")


# Load biến môi trường
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", 30))
REQUEST_DELAY = float(os.getenv("REQUEST_DELAY", 2))
MAX_RETRIES = max(0, int(os.getenv("MAX_RETRIES", 3)))
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/127.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.5 Safari/605.1.15",
]


class PhongVuCrawler:
    def __init__(self):
        self.session = requests.Session()

        self.session.headers.update({
            "User-Agent": os.getenv("USER_AGENT", random.choice(USER_AGENTS)),
            "Accept": (
                "text/html,application/xhtml+xml,"
                "application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
            ),
            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
        })

    def fetch_page(self, url: str) -> str:
        """Download HTML with retry/backoff for transient failures."""
        for attempt in range(MAX_RETRIES + 1):
            try:
                logger.info("Fetching %s (attempt %s/%s)", url, attempt + 1, MAX_RETRIES + 1)
                response = self.session.get(url, timeout=TIMEOUT)
                logger.info("Received status %s for %s", response.status_code, url)
                if response.status_code == 404:
                    logger.warning("Page not found: %s", url)
                    return ""
                if response.status_code == 429 or response.status_code >= 500:
                    response.raise_for_status()
                response.raise_for_status()
                if REQUEST_DELAY > 0:
                    time.sleep(REQUEST_DELAY)
                return response.text
            except requests.RequestException as error:
                if attempt >= MAX_RETRIES:
                    logger.error("Request failed after retries for %s: %s", url, error)
                    return ""
                delay = max(REQUEST_DELAY, 1) * (2 ** attempt)
                logger.warning("Request failed for %s: %s; retrying in %.1fs", url, error, delay)
                time.sleep(delay)
        return ""

    def save_raw_html(self, html: str, filename: str):
        """
        Lưu HTML thô vào data/raw.
        """

        file_path = Path(filename)
        file_path.parent.mkdir(parents=True, exist_ok=True)

        file_path.write_text(
            html,
            encoding="utf-8"
        )

        logger.info("Saved raw HTML: %s", file_path)