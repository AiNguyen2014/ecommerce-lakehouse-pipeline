from __future__ import annotations

import base64
import logging
import os
import time
from typing import Optional

import requests
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

PRODUCTION_TOKEN_URL = "https://api.ebay.com/identity/v1/oauth2/token"
SANDBOX_TOKEN_URL = "https://api.sandbox.ebay.com/identity/v1/oauth2/token"
SCOPE = "https://api.ebay.com/oauth/api_scope"


class EbayAuthError(RuntimeError):
    """Raised when eBay OAuth configuration or authentication fails."""


class TokenManager:
    """Supplies the configured application token and refreshes it when needed."""

    def __init__(
        self,
        access_token: Optional[str] = None,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        token_url: Optional[str] = None,
        timeout: int = 30,
    ) -> None:
        self.access_token = (access_token or os.getenv("EBAY_ACCESS_TOKEN", "")).strip()
        self.client_id = (client_id or os.getenv("EBAY_CLIENT_ID", "")).strip()
        self.client_secret = (client_secret or os.getenv("EBAY_CLIENT_SECRET", "")).strip()
        self.token_url = token_url or os.getenv("EBAY_TOKEN_URL", "").strip() or (
            SANDBOX_TOKEN_URL
            if os.getenv("EBAY_BASE_URL", "").strip().startswith("https://api.sandbox.")
            else PRODUCTION_TOKEN_URL
        )
        self.timeout = timeout

    def get_token(self, force_refresh: bool = False) -> str:
        if self.access_token and not force_refresh:
            return self.access_token
        if not self.client_id or not self.client_secret:
            raise EbayAuthError(
                "EBAY_ACCESS_TOKEN is missing and EBAY_CLIENT_ID/EBAY_CLIENT_SECRET are required to refresh it."
            )
        credentials = f"{self.client_id}:{self.client_secret}".encode("utf-8")
        headers = {
            "Authorization": f"Basic {base64.b64encode(credentials).decode('ascii')}",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        try:
            response = requests.post(
                self.token_url,
                headers=headers,
                data={"grant_type": "client_credentials", "scope": SCOPE},
                timeout=self.timeout,
            )
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise EbayAuthError(f"Unable to refresh eBay application token: {exc}") from exc
        token = payload.get("access_token")
        if not token:
            raise EbayAuthError("eBay OAuth response did not include access_token.")
        self.access_token = token
        logger.info("eBay application token refreshed.")
        return token


def get_application_token(**kwargs: object) -> str:
    """Backward-compatible helper for callers that only need one token."""
    return TokenManager(**kwargs).get_token()  # type: ignore[arg-type]
