"""Phúc Anh source registry."""
from __future__ import annotations

from .networking_devices import normalize_networking_devices


def register_source():
    return normalize_networking_devices
