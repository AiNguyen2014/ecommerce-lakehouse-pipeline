from __future__ import annotations

import logging
import time
from typing import Any, Optional

import requests

from .auth import EbayAuthError, TokenManager
from .rate_limiter import DailyRateLimiter

logger = logging.getLogger(__name__)


class EbayAPIError(RuntimeError):
    """Base exception for eBay Browse API failures."""


class EbayRateLimitError(EbayAPIError):
    """Raised after all 429 retries are exhausted."""


class EbayClient:
    def __init__(
        self,
        token_manager: TokenManager,
        rate_limiter: DailyRateLimiter,
        base_url: str = "https://api.ebay.com/buy/browse/v1",
        timeout: int = 30,
        max_retries: int = 3,
    ) -> None:
        self.token_manager = token_manager
        self.rate_limiter = rate_limiter
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries

    def request(
        self, path: str, marketplace_id: str, params: Optional[dict[str, Any]] = None
    ) -> dict[str, Any]:
        refreshed = False
        for attempt in range(self.max_retries + 1):
            self.rate_limiter.reserve()
            headers = {
                "Authorization": f"Bearer {self.token_manager.get_token(force_refresh=refreshed)}",
                "X-EBAY-C-MARKETPLACE-ID": marketplace_id,
                "Accept": "application/json",
            }
            try:
                response = requests.get(
                    f"{self.base_url}/{path.lstrip('/')}",
                    headers=headers,
                    params=params,
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise EbayAPIError(f"eBay request failed: {exc}") from exc
                time.sleep(2**attempt)
                continue
            if response.status_code == 401 and not refreshed:
                refreshed = True
                continue
            if response.status_code == 429:
                if attempt >= self.max_retries:
                    raise EbayRateLimitError("eBay returned 429 after retries.")
                delay = int(response.headers.get("Retry-After", 2**attempt))
                logger.warning("eBay returned 429; retrying in %ss.", delay)
                time.sleep(delay)
                continue
            if 500 <= response.status_code < 600 and attempt < self.max_retries:
                time.sleep(2**attempt)
                continue
            if response.status_code >= 400:
                raise EbayAPIError(f"eBay API error {response.status_code}: {response.text[:500]}")
            try:
                return response.json()
            except ValueError as exc:
                raise EbayAPIError("eBay returned a non-JSON response.") from exc
        raise EbayAPIError("eBay request failed after retries.")
