"""Shared, source-agnostic normalization utilities.

Only genuinely shared processing logic lives here:
unit normalization, value grammars, quality validation, provenance assembly,
the canonical-dictionary adapter and the orchestration engine.

Source-specific aliases and category-specific rules belong in the per-website
packages, never here.
"""
