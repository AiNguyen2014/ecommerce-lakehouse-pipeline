import logging
import time
from typing import Any, Dict, Optional

import requests

logger = logging.getLogger(__name__)


class EbayAPIError(RuntimeError):
    """Base exception for eBay Browse API failures."""


class EbayAuthError(EbayAPIError):
    """Raised when the access token is invalid or unauthorized."""


class EbayRateLimitError(EbayAPIError):
    """Raised when eBay rate limits the client."""


class EbayClient:
    """Thin HTTP client for eBay Browse API with retry/backoff handling."""

    def __init__(
        self,
        access_token: str,
        base_url: str = "https://api.sandbox.ebay.com",
        marketplace_id: str = "EBAY_US",
        timeout: int = 30,
        max_retries: int = 3,
    ) -> None:
        self.access_token = access_token
        self.base_url = base_url.rstrip("/")
        self.marketplace_id = marketplace_id
        self.timeout = timeout
        self.max_retries = max_retries

    def _common_headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self.access_token}",
            "X-EBAY-C-MARKETPLACE-ID": self.marketplace_id,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        retry_count: int = 0,
    ) -> Dict[str, Any]:
        url = f"{self.base_url}{path}"
        headers = self._common_headers()

        try:
            response = requests.request(
                method=method,
                url=url,
                headers=headers,
                params=params,
                json=json_body,
                timeout=self.timeout,
            )
        except requests.exceptions.Timeout:
            logger.error("[ERROR] Request timed out for %s %s.", method, url)
            raise
        except requests.exceptions.RequestException as exc:
            logger.error("[ERROR] HTTP request failed for %s %s: %s", method, url, exc)
            raise EbayAPIError(f"Request failed: {exc}") from exc

        status_code = response.status_code
        if status_code == 401:
            logger.error("[ERROR] 401 Unauthorized. Access token may be expired or missing required scope.")
            raise EbayAuthError("Unauthorized access to eBay API.")

        if status_code == 429:
            if retry_count < self.max_retries:
                delay = (2 ** retry_count) * 2
                logger.warning("[WARN] Rate limit hit (429). Retrying in %s seconds (%s/%s).", delay, retry_count + 1, self.max_retries)
                time.sleep(delay)
                return self._request(method, path, params=params, json_body=json_body, retry_count=retry_count + 1)
            logger.error("[ERROR] Rate limited by eBay after multiple retries.")
            raise EbayRateLimitError("Too many requests to eBay API.")

        if 500 <= status_code < 600:
            if retry_count < self.max_retries:
                delay = (2 ** retry_count) + 1
                logger.warning("[WARN] Server error %s for %s. Retrying in %s seconds (%s/%s).", status_code, path, delay, retry_count + 1, self.max_retries)
                time.sleep(delay)
                return self._request(method, path, params=params, json_body=json_body, retry_count=retry_count + 1)
            logger.error("[ERROR] eBay server error %s for %s after retries.", status_code, path)
            raise EbayAPIError(f"eBay server error: {status_code}")

        if status_code >= 400:
            try:
                error_payload = response.json()
            except ValueError:
                error_payload = {"message": response.text}
            logger.error("[ERROR] API request failed with status %s: %s", status_code, error_payload)
            raise EbayAPIError(f"eBay API error {status_code}: {error_payload}")

        if not response.content:
            return {}

        try:
            return response.json()
        except ValueError:
            logger.warning("[WARN] Response was not JSON for %s %s.", method, path)
            return {"raw_response": response.text}

    def search_items(
        self,
        keyword: str,
        limit: int = 10,
        offset: int = 0,
        category_ids: Optional[str] = None,
        filter_keywords: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Search eBay item summaries using the Browse API."""
        params: Dict[str, Any] = {
            "q": keyword,
            "limit": max(1, min(limit, 200)),
            "offset": max(0, offset),
        }
        if category_ids:
            params["category_ids"] = category_ids
        if filter_keywords:
            params["filter"] = filter_keywords

        logger.info("[INFO] Searching keyword: %s | offset=%s | limit=%s", keyword, offset, params["limit"])
        return self._request("GET", "/buy/browse/v1/item_summary/search", params=params)

    def get_item(self, item_id: str) -> Dict[str, Any]:
        """Fetch detailed information for a single item."""
        logger.info("[INFO] Fetching item details for item_id=%s", item_id)
        return self._request("GET", f"/buy/browse/v1/item/{item_id}")
