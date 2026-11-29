"""Deterministic warranty-text classification for the AI review response.

Splits a warranty document into sentence segments and classifies each into:

* ``claim``            - concrete warranty evidence (duration, scope, place,
                         exchange policy) that can be kept as product evidence.
* ``policy_scoped``    - retailer-wide warranty policy/service statements that
                         apply across many products; kept only with explicit
                         source/policy scope, never as product-specific claims.
* ``promotion``        - retail promotion/navigation text (installments, free
                         delivery, "Chi tiết" CTA links, service marketing).
* ``noise_or_empty``   - no meaningful text.

A whole document is then grouped:

* ``claim_dominant``   - at least one concrete claim, no promotion-dominant
                         text; safe candidate for curated review.
* ``mixed``            - claims mixed with promotion/policy; quarantine.
* ``policy_only``      - only policy-scoped statements; keep only with source
                         scope, mark ``insufficient_evidence`` for RAG.
* ``promotion_only``   - pure promotion/navigation; remove from evidence.
* ``insufficient_evidence`` - nothing usable.

No LLM, no rewriting: segments are quoted verbatim from the normalized text
so the original crawl output stays intact and audit-able.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

_CLAIM_RE = re.compile(
    r'(bảo\s*hành\s+\d+\s*(tháng|năm|month|year)'
    r'|bảo\s*hành\s+(toàn\s*cầu|chính\s*hãng|tận\s*nơi|tại\s*nơi\s*sử\s*dụng)'
    r'|thân\s*máy\s+\d+\s*(tháng|năm)'
    r'|bóng\s*đèn\s*[:\s]*\d+\s*(tháng|hoặc|giờ)'
    r'|đổi\s+(mới|1\s*đổi\s*1)\s*(trong\s*)?\d+\s*ngày'
    r'|warranty\s+\d+\s*(month|year)|guarantee)',
    re.I)
_POLICY_RE = re.compile(
    r'(chế\s*độ\s*bảo\s*hành|bảo\s*hành\s+mở\s*rộng|dịch\s*vụ\s*bảo\s*hành'
    r'|tra\s*cứu\s*bảo\s*hành|bảo\s*hành\s+tận\s*tâm|đội\s*ngũ\s+bảo\s*hành'
    r'|hỗ\s*trợ\s*kỹ\s*thuật\s+tận\s*tâm|khách\s*hàng\s*sẽ\s*được\s*hưởng'
    r'|đơn\s*vị\s*bán\s*lẻ\s+uy\s*tín)',
    re.I)
_PROMO_RE = re.compile(
    r'(trả\s*góp|lãi\s*suất\s*0\s*%|giao\s*hàng\s+(nhanh|miễn\s*phí)'
    r'|miễn\s*phí\s*giao\s*hàng|ưu\s*đãi|khuyến\s+mãi|khuyến\s*mại|góc\s*mắt'
    r'|cam\s*đoan\s+cung\s*cấp\s+sản\s*phẩm\s+máy\s*tính\s*để\s*bàn\s+chính\s*hãng'
    r'|mức\s*giá\s+hợp\s*lý|mua\s*hàng|chất\s*lượng\s+cao\b)',
    re.I)
_CTA_RE = re.compile(r'^\s*(chi\s*tiết|xem\s*thêm|view\s*more|đăng\s*ký)\s*$', re.I)


@dataclass
class WarrantyClassification:
    doc_id: str
    product_key: str
    source_name: str
    group: str
    segments: list[dict] = field(default_factory=list)
    usable_claim_segments: list[str] = field(default_factory=list)


def _split_segments(text: str) -> list[str]:
    """Split normalized single-line warranty text into sentence segments.

    The crawler joins facts with a single space; we re-segment on capital
    starts after a period/full stop or on the known CTA token, keeping the
    original wording untouched.
    """
    segments: list[str] = []
    # Split on explicit newlines first, then on '. ' boundaries that start a
    # sentence with an uppercase letter.
    for line in (text.split('\n') if text else [text]):
        parts = re.split(r'(?<=[.!?])\s+(?=[A-ZÀ-ỸĐ])(?!\d)', line)
        for part in parts:
            part = part.strip()
            if part:
                segments.append(part)
    return segments


def classify_segment(segment: str) -> str:
    seg = segment.strip()
    if not seg:
        return 'noise_or_empty'
    if _CTA_RE.match(seg):
        return 'promotion'
    if _PROMO_RE.search(seg):
        return 'promotion'
    if _CLAIM_RE.search(seg):
        return 'claim'
    if _POLICY_RE.search(seg):
        return 'policy_scoped'
    # Unknown short fragments are not evidence.
    return 'insufficient_evidence' if len(seg) < 8 else 'policy_scoped'


def classify_warranty_document(doc: dict) -> WarrantyClassification:
    """Classify one warranty document. Deterministic, pure, no LLM.

    Normalized warranty text is usually a single line with no sentence
    punctuation, so document-level signal (regex over the full text) is the
    reliable basis for the group label; per-segment labels are provided for
    audit but do not drive the group when segmentation is coarse.
    """
    text = (doc.get('text') or '').strip()
    segments = _split_segments(text)
    classified = [{'segment': s, 'class': classify_segment(s)} for s in segments]
    claims = [m.group(0).strip() for m in _CLAIM_RE.finditer(text) if m.group(0).strip()]
    has_claim = bool(claims)
    has_promo = bool(_PROMO_RE.search(text))
    has_policy = bool(_POLICY_RE.search(text))

    if not text or (not has_claim and not has_promo and not has_policy):
        group = 'insufficient_evidence'
    elif not has_claim:
        group = 'promotion_only' if has_promo else 'policy_only'
    else:
        # Concrete claim present. If promo text co-occurs, the doc needs
        # cleaning -> mixed; otherwise it is a clean claim candidate.
        group = 'mixed' if (has_promo or has_policy) else 'claim_dominant'

    return WarrantyClassification(
        doc_id=doc.get('document_id') or '',
        product_key=doc.get('product_key') or '',
        source_name=doc.get('source_name') or '',
        group=group,
        segments=classified,
        usable_claim_segments=claims,
    )


GROUP_PRIORITY_FOR_QUARANTINE = ('claim_dominant', 'mixed', 'policy_only',
                                 'promotion_only', 'insufficient_evidence')
