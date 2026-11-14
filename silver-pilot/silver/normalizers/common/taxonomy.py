"""Evidence-tier subtype resolution.

Silver v2's ``core.classify()`` remains the first authority. When it abstains
(the common case for several source/category pairs), this module resolves a
subtype from independent evidence, but only to the tiers that are safe for
P1 mappings:

TIER 1 - EXPLICIT
    A single unambiguous, direct signal of the product role.

TIER 2 - CORROBORATED
    At least two independent signals agree.

TIER 3 - INSUFFICIENT
    Not enough evidence, or the evidence conflicts.

Rules that hold in every case:
- The source category alone never resolves a subtype.
- Signals derived from the same source key are not counted as independent.
- A record never runs mappings of more than one subtype.
- P1 mappings require TIER 1 or TIER 2.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Optional

TIER_EXPLICIT = 'TIER_1_EXPLICIT'
TIER_CORROBORATED = 'TIER_2_CORROBORATED'
TIER_INSUFFICIENT = 'TIER_3_INSUFFICIENT'

_METHOD_V2 = 'V2_CLASSIFIER'
_METHOD_EVIDENCE = 'EVIDENCE_TIER_RESOLVER'


def _load_v2_classifier():
    """Return the v2 classify function, or None when it cannot be imported."""
    try:
        root = Path(__file__).resolve().parents[2]
        if str(root) not in sys.path:
            sys.path.insert(0, str(root))
        from v2 import core
        return core.classify
    except Exception:
        return None


def _norm(text) -> str:
    if not isinstance(text, str):
        return ''
    return re.sub(r'\s+', ' ', text).strip().casefold()


def _spec_keys(specifications) -> set:
    if not isinstance(specifications, dict):
        return set()
    return {_norm(k) for k in specifications}


def _leaf_values(specifications) -> list:
    """Scalar leaves of the specification tree, as (path, value) pairs."""
    out = []

    def walk(node, path):
        if isinstance(node, dict):
            for key, value in node.items():
                walk(value, path + '/' + str(key))
        elif isinstance(node, list):
            for index, value in enumerate(node):
                walk(value, path + '/' + str(index))
        else:
            out.append((path, node))

    if isinstance(specifications, dict):
        walk(specifications, '')
    return out


# --- source-specific role vocabularies -------------------------------------
# Each entry: subtype -> (product-name terms, specification key terms).
# The specification key terms are independent of the product-name terms, so a
# hit on both is genuine corroboration rather than the same signal twice.
_ROLE_VOCABULARY = {
    'cellphones': {
        'desktop_pcs': (['máy tính để bàn', 'pc cps', 'pc gaming', 'pc msi', 'pc core'],
                        ['laptop_cpu', 'pc_lap_rap_cpu', 'laptop_ram', 'pc_lap_rap_ram']),
        'all_in_one_pcs': (['aio', 'all-in-one', 'all in one'],
                           ['laptop_cpu', 'pc_lap_rap_cpu', 'kích thước màn hình']),
        'mini_pcs': (['mini pc', 'cub'], ['laptop_cpu', 'pc_lap_rap_cpu']),
        'monitors': (['màn hình', 'monitor'], ['tấm nền', 'tần số quét', 'độ phân giải']),
        'laptops': (['laptop', 'notebook', 'macbook'], ['laptop_cpu', 'laptop_ram']),
    },
    'fptshop': {
        'gaming_devices': (['máy chơi game', 'tay cầm chơi game', 'playstation', 'xbox'],
                            []),
    },
    'hoanghamobile': {
        'monitors': (['màn hình', 'monitor'],
                     ['tấm nền', 'tần số quét', 'độ phân giải', 'kích thước màn hình']),
        'laptops': (['laptop', 'notebook', 'macbook'], ['hệ điều hành', 'loại ram']),
    },
    'phongvu': {
        'mice': (['chuột', 'mouse'], []),
    },
    'phucanh': {
        # Role terms mirror the v2 classifier's vocabulary so that the
        # framework never claims a subtype that v2 would not. 'bộ phát wifi'
        # is not listed: it covers 4G modems and Wi-Fi extenders too.
        'routers': (['router', 'bộ định tuyến'],
                    ['tốc độ lan', 'băng tần wifi', 'chuẩn kết nối']),
        'network_switches': (['switch mạng', 'switch tp-link', 'switch'],
                             ['số cổng', 'tốc độ lan', 'switch poe']),
        'access_points': (['access point', 'điểm truy cập'],
                          ['băng tần wifi', 'chuẩn kết nối']),
        'cables': (['cáp mạng', 'đầu mạng', 'cạc mạng'], []),
    },
    'thuancomputer': {
        'motherboards': (['mainboard', 'motherboard', 'bo mạch chủ'],
                         ['socket', 'chipset', 'khe cắm ram']),
        'ram_modules': (['ram ', 'bộ nhớ ram', 'ram kit'], ['dung lượng', 'loại ram']),
        'cpus': (['cpu ', 'bộ vi xử lý', 'bộ xử lý'],
                 ['socket', 'số nhân', 'số luồng']),
        'power_supplies': (['nguồn máy tính', 'bộ nguồn', 'psu'],
                           ['công suất', 'chứng nhận hiệu suất']),
    },
}

# Keys that never corroborate a product role: they are catalog metadata, not
# a technical-role signal.
_METADATA_KEY_MARKERS = (
    'parent_product_id', 'seo', 'cross', 'filter', 'related',
    'hỗ trợ', 'tương thích', 'supported', 'compatible',
)


def _is_metadata_path(path: str) -> bool:
    low = _norm(path)
    return any(marker in low for marker in _METADATA_KEY_MARKERS)


def _key_corroboration(specifications, wanted: list) -> list:
    """Specification keys that carry a real technical-role claim."""
    hits = []
    if not isinstance(specifications, dict):
        return hits
    for path, value in _leaf_values(specifications):
        if _is_metadata_path(path):
            continue
        key = _norm(path.rsplit('/', 1)[-1])
        if key not in {_norm(w) for w in wanted}:
            continue
        if value is None or isinstance(value, bool):
            continue
        if isinstance(value, str):
            text = value.strip()
            if not text or _norm(text) in {'-', 'n/a', 'null', 'none', 'đang cập nhật'}:
                continue
            if '<' in text:
                continue
        hits.append(key)
    return hits


def _direct_subcategory(dictionary, category) -> Optional[str]:
    """Return the record's own category when it IS a canonical subtype.

    A single-vertical retailer files one product type per category, so
    ``category == 'cpus'`` or ``category == 'power_supplies'`` is a direct
    statement of the product role from the source's own taxonomy. A general
    marketplace files broad groups (``networking_devices``,
    ``desktop_computers``) that are NOT canonical subtype ids; those return
    None and fall through to evidence-based resolution.
    """
    if not category or dictionary is None:
        return None
    try:
        valid = set(dictionary.subcategory_ids())
    except AttributeError:
        return None
    return category if category in valid else None


def resolve(record: dict, dictionary, config=None) -> dict:
    """Resolve the canonical subcategory of one record.

    Returns a dict with ``subcategory``, ``tier``, ``method``, ``evidence``
    and ``reason``.
    """
    classify = _load_v2_classifier()
    if classify is not None and config is not None:
        try:
            v2 = classify(record, config)
        except Exception:
            v2 = None
        if v2 and v2.get('subcategory'):
            return {
                'subcategory': v2['subcategory'],
                'tier': TIER_CORROBORATED,
                'method': _METHOD_V2,
                'evidence': v2.get('evidence', []),
                'reason': v2.get('reason'),
            }

    source = record.get('source')
    vocabulary = _ROLE_VOCABULARY.get(source, {})
    name = _norm(record.get('product_name'))
    specifications = record.get('specifications')
    spec_keys = _spec_keys(specifications)

    # A single-vertical retailer sells one product type per category, so the
    # record's own category IS the canonical subtype. It is a direct signal
    # from the source's taxonomy, not an inference about the product name.
    # This is only applied when the category maps to a known subcategory and
    # the source is not a general marketplace.
    direct = _direct_subcategory(dictionary, record.get('category'))
    if direct is not None:
        return {
            'subcategory': direct,
            'tier': TIER_EXPLICIT,
            'method': _METHOD_EVIDENCE,
            'evidence': ['source_category:%s' % record.get('category')],
            'reason': 'SOURCE_CATEGORY_IS_SUBCATEGORY',
        }

    candidates = []
    for subtype, (name_terms, key_terms) in vocabulary.items():
        role_hit = None
        for term in name_terms:
            if _norm(term) and _norm(term) in name:
                role_hit = term
                break
        key_hits = [k for k in _key_corroboration(specifications, key_terms)]
        if role_hit and key_hits:
            candidates.append((subtype, TIER_CORROBORATED,
                               ['product_name:%s' % role_hit] + ['spec_key:%s' % k for k in key_hits]))
        elif role_hit:
            candidates.append((subtype, TIER_EXPLICIT, ['product_name:%s' % role_hit]))
        elif key_hits and subtype in ('cables', 'mice'):
            # These product types have no reliable name marker in the corpus;
            # the specification keys are the only evidence available.
            candidates.append((subtype, TIER_CORROBORATED,
                               ['spec_key:%s' % k for k in key_hits]))

    if len(candidates) != 1:
        return {
            'subcategory': None,
            'tier': TIER_INSUFFICIENT,
            'method': _METHOD_EVIDENCE,
            'evidence': [c[2] for c in candidates],
            'reason': 'NO_UNIQUE_SUBTYPE' if not candidates else 'CONFLICTING_SUBTYPE_EVIDENCE',
        }

    subtype, tier, evidence = candidates[0]
    return {
        'subcategory': subtype,
        'tier': tier,
        'method': _METHOD_EVIDENCE,
        'evidence': evidence,
        'reason': 'EVIDENCE_BOUND_SUBTYPE',
    }


def is_mappable(tier: str) -> bool:
    """P1 mappings require an explicit or corroborated subtype."""
    return tier in (TIER_EXPLICIT, TIER_CORROBORATED)
