"""Validate pure-data category inventories without importing crawler runtimes."""
import re


def validate_categories(categories):
    if not isinstance(categories, dict) or not categories:
        raise ValueError("CATEGORIES must be a non-empty dictionary")
    for key, entry in categories.items():
        if not isinstance(key, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_]*", key) or key == "all":
            raise ValueError(f"Invalid category key: {key}")
        if not isinstance(entry, dict):
            raise ValueError(f"{key}: category metadata must be a dictionary")
        if not isinstance(entry.get("name"), str) or not entry["name"]:
            raise ValueError(f"{key}: name is required")
        if type(entry.get("enabled")) is not bool:
            raise ValueError(f"{key}: enabled must be boolean")
        if entry.get("schedule_tier") not in {"daily", "weekly", "monthly"}:
            raise ValueError(f"{key}: invalid schedule tier")
        pages = entry.get("max_pages")
        if pages is not None and (type(pages) is not int or pages < 1):
            raise ValueError(f"{key}: max_pages must be positive or None")
        if type(entry.get("priority")) is not int:
            raise ValueError(f"{key}: priority must be integer")
        if not (isinstance(entry.get("url"), str) and entry["url"].startswith("https://")):
            if not isinstance(entry.get("api_params"), dict) or not entry["api_params"]:
                raise ValueError(f"{key}: HTTPS URL or API parameters are required")
