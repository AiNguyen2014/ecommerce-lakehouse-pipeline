"""Thuận Computer source registry."""
from __future__ import annotations

from .motherboards import normalize_motherboards


def register_source():
    return normalize_motherboards
