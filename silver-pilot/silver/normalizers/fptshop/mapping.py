"""FPT Shop source registry."""
from __future__ import annotations

from .gaming_devices import normalize_gaming_devices


def register_source():
    return normalize_gaming_devices
