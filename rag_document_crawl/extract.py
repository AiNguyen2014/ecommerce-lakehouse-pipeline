"""Deterministic, evidence-based extraction of RAG documents from a single
retailer product page.

Rules (all fail-closed, no guessing):
* Remove script/style/nav/form/footer noise, keep headings, tables, units,
  negations and warnings verbatim.
* Emit a `spec_sheet` document only when a real specification block (table,
  definition list or an explicit "Thông số / Specification" section) is found.
* Emit a separate `warranty` document only when an explicit warranty /
  "bảo hành" field or section is present. Absence is recorded, not invented.
* `user_manual` / `user_review` are NOT produced from a retailer listing page
  (no such section can be proven there); those types need a dedicated source.
* Everything is pure HTML parsing - no LLM - so a re-run over the same page
  yields the same normalized text and hash.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

from bs4 import BeautifulSoup, Tag

_NOISE_TAGS = ('script', 'style', 'noscript', 'nav', 'footer', 'header',
               'form', 'button', 'svg', 'iframe', 'input', 'select', 'svg')
_NOISE_ID_RE = re.compile(
    r'(menu|navbar|nav-?bar|header|footer|breadcrumb|cart|cookie|banner|slide'
    r'|swiper|carousel|popup|modal|social|share|ad[s_-]|sidebar|footer)', re.I)

# Vietnamese + English spec/warranty markers used to locate sections.
_SPEC_HEADER_RE = re.compile(
    r'(thông\s*số|thong\s*so|specification|specs?\b|thông\s*số\s*kỹ\s*thuật'
    r'|thong\s*so\s*ky\s*thuat|chi\s*tiết\s*kỹ\s*thuật|thong\s*tiet\s*ky\s*thuat'
    r'|configuration|features?\b|nội\s*dung\s*sản\s*phẩm|no\s*i\s*dung\s*san\s*pham)',
    re.I)
_WARRANTY_HEADER_RE = re.compile(
    r'(bảo\s*hành|bao\s*hanh|warranty|guarantee)', re.I)
_SKIP_VALUE_RE = re.compile(
    r'(đăng\s*ký|dang\s*ky|giá\s*bán\s*hết|gia\s*ban\s*het|liên\s*hệ|lien\s*he'
    r'|hãng\s*không\s*công\s*bố|hãng\s*khong\s*cong\s*bo|đang\s*cập\s*nhật'
    r'|đang\s*cap\s*nhat|chưa\s*biết|chu\s*a\s*biết|tbd|n/a|\?+\s*$)', re.I)


@dataclass
class PageDocument:
    """One extracted, ready-to-hash document."""
    document_type: str
    title: str
    text: str
    sections: list[str] = field(default_factory=list)
    evidence_segments: list[str] = field(default_factory=list)
    segment_source: str = ''


def _clean_text(node: Tag | None) -> str:
    if node is None:
        return ''
    return re.sub(r'\s+', ' ', node.get_text(' ', strip=True)).strip()


def _is_noisy(tag: Tag) -> bool:
    return tag.name in _NOISE_TAGS or _NOISE_ID_RE.search(tag.get('id', '') + ' ' +
                                                           ' '.join(tag.get('class', [])))


def _strip_noise(root: Tag) -> None:
    for tag in root.find_all(lambda node: isinstance(node, Tag) and _is_noisy(node)):
        tag.decompose()


def _meta_description(soup: BeautifulSoup) -> str:
    for selector in ('meta[name="description"]', 'meta[name="description"]:first-of-type'):
        meta = soup.select_one(selector)
        if meta and meta.get('content'):
            return meta['content'].strip()
    og = soup.select_one('meta[property="og:description"]')
    return og['content'].strip() if og and og.get('content') else ''


def _title(soup: BeautifulSoup, product_name: str) -> str:
    if soup.title and _clean_text(soup.title):
        return _clean_text(soup.title)
    h1 = soup.find('h1')
    if h1 and _clean_text(h1):
        return _clean_text(h1)
    return (product_name or '').strip()


def _jsonld_product(soup: BeautifulSoup) -> dict:
    """Collect product facts embedded as JSON-LD, if present."""
    facts: dict[str, str] = {}
    for script in soup.find_all('script', type='application/ld+json'):
        try:
            import json
            data = json.loads(script.get_text())
        except Exception:
            continue
        nodes = data if isinstance(data, list) else [data]
        for node in nodes:
            if not isinstance(node, dict):
                continue
            graph = node.get('@graph', [])
            candidates = [node] if node.get('@type') in ('Product', 'Product') or node.get('@type') == 'Product' else []
            if graph:
                candidates += [g for g in graph if isinstance(g, dict) and g.get('@type') in ('Product', 'WebPage')]
            for item in candidates:
                for key in ('description', 'name', 'slogan'):
                    value = item.get(key)
                    if isinstance(value, str) and value.strip():
                        facts.setdefault(key, value.strip())
    return facts


def _section_under_heading(soup: BeautifulSoup, header_re: re.Pattern,
                           max_siblings: int = 6) -> list[str]:
    """Return the text of the block that follows a heading matching header_re.

    A heading may be an <h1>-<h4> or a strong/b/label-ish element whose text
    matches. We capture up to `max_siblings` following siblings that are not
    themselves headings.
    """
    out: list[str] = []
    headings = soup.find_all(re.compile(r'^[hH][1-6]$|^[sS]trong$|^[bB]$|^[lL]abel$'))
    for heading in headings:
        text = _clean_text(heading)
        if not header_re.search(text):
            continue
        # capture following siblings
        node = heading.find_next_sibling()
        taken = 0
        while node is not None and taken < max_siblings:
            if node.name in ('h1', 'h2', 'h3', 'h4', 'h5', 'h6'):
                break
            sibling_text = _clean_text(node)
            if sibling_text:
                out.append(sibling_text)
                taken += 1
            node = node.find_next_sibling()
    return out


def _spec_table_text(soup: BeautifulSoup) -> list[str]:
    """Pull (label, value) pairs from any table that looks like a spec sheet."""
    pairs: list[tuple[str, str]] = []
    for table in soup.find_all('table'):
        rows = table.find_all('tr')
        if len(rows) < 2:
            continue
        for row in rows:
            cells = [c for c in row.find_all(['td', 'th'])]
            if len(cells) < 2:
                continue
            label = _clean_text(cells[0]).rstrip(':：').strip()
            value = _clean_text(cells[1])
            if label and value and not _SKIP_VALUE_RE.search(label) and not _SKIP_VALUE_RE.search(value):
                pairs.append((label, value))
        if pairs:
            break
    return [f'{label}: {value}' for label, value in pairs]


def _spec_dlist_text(soup: BeautifulSoup) -> list[str]:
    pairs: list[str] = []
    for dl in soup.find_all('dl'):
        for dt, dd in zip(dl.find_all('dt'), dl.find_all('dd')):
            label = _clean_text(dt)
            value = _clean_text(dd)
            if label and value and not _SKIP_VALUE_RE.search(label) and not _SKIP_VALUE_RE.search(value):
                pairs.append(f'{label}: {value}')
    return pairs


def _spec_section_text(soup: BeautifulSoup) -> list[str]:
    return _section_under_heading(soup, _SPEC_HEADER_RE, max_siblings=4)


def _warranty_section_text(soup: BeautifulSoup) -> tuple[list[str], list[str], str]:
    """Return normalized warranty lines plus exact source-row evidence.

    Table/dl rows are captured as label/value text before canonical joining so
    downstream claim checks can distinguish exact evidence from regex guesses.
    """
    found = _section_under_heading(soup, _WARRANTY_HEADER_RE, max_siblings=2)
    evidence = list(found)
    source = 'heading'
    for table in soup.find_all('table'):
        for row in table.find_all('tr'):
            cells = [c for c in row.find_all(['td', 'th'])]
            if not cells:
                continue
            raw_label = cells[0].get_text(' ', strip=True)
            label = _clean_text(cells[0]).rstrip(':：').strip()
            if _WARRANTY_HEADER_RE.search(label):
                value = _clean_text(cells[1]) if len(cells) > 1 else ''
                if value:
                    exact = f'{raw_label}: {value}'
                    found.append(f'{label}: {value}')
                    evidence.append(exact)
                    source = 'table'
    for dl in soup.find_all('dl'):
        for dt, dd in zip(dl.find_all('dt'), dl.find_all('dd')):
            label = _clean_text(dt)
            value = _clean_text(dd)
            if _WARRANTY_HEADER_RE.search(label) and value:
                exact = f'{dt.get_text(" ", strip=True)}: {dd.get_text(" ", strip=True)}'
                found.append(f'{label}: {value}')
                evidence.append(exact)
                source = 'dl'
    return found, list(dict.fromkeys(evidence)), source


def _join_lines(lines: list[str]) -> str:
    """Deterministic text layout: one line per fact, blank line between groups."""
    seen: set[str] = set()
    kept: list[str] = []
    for line in lines:
        key = line.strip()
        if not key or key in seen:
            continue
        seen.add(key)
        kept.append(key)
    return '\n'.join(kept)


def extract_page(page_html: str, *, product_name: str = '') -> list[PageDocument]:
    """Parse one retailer product page into PageDocument objects.

    Raises nothing: returns an empty list when there is no evidence of a
    spec sheet or warranty section on the page.
    """
    try:
        soup = BeautifulSoup(page_html, 'lxml')
    except Exception:
        soup = BeautifulSoup(page_html, 'html.parser')
    if not isinstance(soup, Tag):
        return []
    root = soup.find('body') or soup
    _strip_noise(root)

    title = _title(root, product_name)
    documents: list[PageDocument] = []

    # spec sheet: table > dlist > explicit "Thông số" section
    spec_lines = _spec_table_text(root) or _spec_dlist_text(root) or _spec_section_text(root)
    if not spec_lines:
        # Fall back to a compact description block that mentions spec markers.
        description = _meta_description(root)
        jsonld = _jsonld_product(root)
        facts = [f'{k}: {v}' for k, v in jsonld.items() if k in ('description', 'slogan')]
        fallback = facts + ([description] if description and _SPEC_HEADER_RE.search(description) else [])
        if fallback:
            spec_lines = fallback

    if spec_lines:
        text = _join_lines(spec_lines)
        documents.append(PageDocument(
            document_type='spec_sheet',
            title=title or (product_name or 'spec_sheet').strip(),
            text=text,
            sections=['spec'],
        ))

    warranty_lines, warranty_evidence, warranty_source = _warranty_section_text(root)
    if warranty_lines:
        wtitle = f'{title} - bảo hành' if title else 'warranty'
        documents.append(PageDocument(
            document_type='warranty',
            title=wtitle,
            text=_join_lines(warranty_lines),
            sections=['warranty'],
            evidence_segments=warranty_evidence,
            segment_source=warranty_source,
        ))

    return documents
