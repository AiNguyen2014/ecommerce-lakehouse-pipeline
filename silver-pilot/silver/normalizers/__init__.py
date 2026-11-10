"""Source-specific normalization framework for the Silver layer.

This package is ADDITIVE to the frozen Silver v2 implementation in ``silver/v2``.
It reuses the v2 canonical dictionary, taxonomy and provenance conventions through
thin adapters instead of redefining them.

Nothing here writes to Bronze, to the Iceberg publication table, or to Ozone.
"""
