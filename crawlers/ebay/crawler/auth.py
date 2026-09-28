import logging
import os
from typing import Optional

import requests
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


def _get_required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing environment variable: {name}")
    return value


def get_application_token(
    token_url: Optional[str] = None,
    client_id: Optional[str] = None,
    client_secret: Optional[str] = None,
    timeout: int = 30,
) -> str:
    """Get an application access token for eBay OAuth 2.0 client credentials flow."""
    token_url = token_url or "https://api.sandbox.ebay.com/identity/v1/oauth2/token"
    client_id = client_id or _get_required_env("EBAY_CLIENT_ID")
    client_secret = client_secret or _get_required_env("EBAY_CLIENT_SECRET")

    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
    }
    data = {
        "grant_type": "client_credentials",
        "scope": "https://api.ebay.com/oauth/api_scope",
    }

    try:
        logger.info("[INFO] Authenticating with eBay...")
        response = requests.post(
            token_url,
            headers=headers,
            data=data,
            auth=(client_id, client_secret),
            timeout=timeout,
        )

        if response.status_code == 401:
            logger.error("[ERROR] Authentication failed: 401 Unauthorized. Check EBAY_CLIENT_ID and EBAY_CLIENT_SECRET.")
        elif response.status_code == 403:
            logger.error("[ERROR] Authentication failed: 403 Forbidden. Confirm sandbox app permissions and scope.")
        elif response.status_code >= 400:
            logger.error("[ERROR] Authentication request failed with status %s.", response.status_code)

        response.raise_for_status()

        payload = response.json()
        access_token = payload.get("access_token")
        if not access_token:
            raise RuntimeError("OAuth response did not include an access_token.")

        logger.info("[INFO] Authentication successful.")
        return access_token
    except requests.exceptions.Timeout:
        logger.exception("[ERROR] Authentication request timed out.")
        raise
    except requests.exceptions.RequestException as exc:
        logger.exception("[ERROR] OAuth authentication failed: %s", exc)
        raise RuntimeError(f"Unable to fetch application access token: {exc}") from exc
    except ValueError as exc:
        logger.exception("[ERROR] Missing or invalid environment configuration: %s", exc)
        raise
