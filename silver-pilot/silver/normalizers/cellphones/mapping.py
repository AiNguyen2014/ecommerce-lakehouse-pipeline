"""CellphoneS source registry."""
from __future__ import annotations

from .desktop_computers import normalize_desktop_computers


def register_source():
    return normalize_desktop_computers
