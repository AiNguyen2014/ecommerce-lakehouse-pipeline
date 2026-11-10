"""Hoàng Hà Mobile source registry."""
from __future__ import annotations

from .computer_monitors import normalize_computer_monitors


def register_source():
    return normalize_computer_monitors
