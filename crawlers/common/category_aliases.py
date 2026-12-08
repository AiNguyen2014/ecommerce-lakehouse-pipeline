"""Canonical category names shared by crawler adapters."""

CATEGORY_ALIASES = {
    "monitor": "computer_monitors",
    "camera": "cameras",
    "ram": "ram_modules",
}


def canonical_category(category: str) -> str:
    """Return the Silver taxonomy category while preserving source separately."""
    return CATEGORY_ALIASES.get(category, category)
