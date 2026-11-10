"""Phong Vũ source registry."""
from __future__ import annotations

from .pc_components import normalize_pc_components


def register_source():
    return normalize_pc_components
