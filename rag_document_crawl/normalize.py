"""Deterministic text normalization, hashing and stable document IDs.

No LLM summarization: collapse whitespace only, keep numbers, units and
negations exactly as the source text has them.
"""
from __future__ import annotations

import hashlib
import re
import unicodedata

_WS = re.compile(r'\s+')


def normalize_text(raw: str | None) -> str | None:
    """NFC + strip + collapse whitespace. Returns None if nothing remains."""
    if raw is None:
        return None
    text = unicodedata.normalize('NFC', str(raw))
    text = _WS.sub(' ', text).strip()
    return text or None


def content_hash(normalized_text: str) -> str:
    """SHA-256 of the normalized text that will actually be delivered."""
    return hashlib.sha256(normalized_text.encode('utf-8')).hexdigest()


def document_id(source_url: str, document_type: str) -> str:
    """Stable identity from canonical URL + document type, not fetch time."""
    import re as _re
    from urllib.parse import urlsplit, urlunsplit
    url = (source_url or '').strip()
    parsed = urlsplit(url)
    host = (parsed.hostname or '').lower()
    path = _re.sub(r'/+', '/', parsed.path or '').rstrip('/')
    canonical = urlunsplit((parsed.scheme.lower() or 'https', host, path,
                            parsed.query, ''))
    digest = hashlib.sha256(f'{document_type}|{canonical}'.encode('utf-8')).hexdigest()
    return f'{document_type}-{digest[:24]}|{host}'
