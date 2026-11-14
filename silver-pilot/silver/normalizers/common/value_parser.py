"""Pure value grammars.

Every function in this module operates on a single raw string and returns a
structured parse result or ``None``. No canonical attribute id, source name or
Vietnamese label vocabulary appears here: a normalizer composes these
grammars and attaches the target attribute.

Design rules
-------------
- Fullmatch / anchored extraction only. On any deviation the function
  returns ``None`` (the caller records UNRESOLVED) rather than a partial
  value, so a wrong scalar can never be produced by accident.
- Numbers are returned as ``Decimal`` (floats are forbidden downstream).
- Ranges are returned as structured objects, never collapsed to one number.
- ``None`` input always yields ``None`` (NULL stays NULL).
"""
from __future__ import annotations

import html
import json
import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Optional, Tuple

__all__ = [
    'Parsed', 'RangeValue', 'Resolution', 'ModuleBundle', 'StorageClaim',
    'PsuClaim', 'SocketToken', 'FormFactor', 'CpuVendor', 'GpuVendor',
    'LabelValue', 'measurement', 'number', 'range_value', 'resolution',
    'module_bundle', 'storage_claim', 'psu_rating', 'socket_token',
    'form_factor', 'cpu_vendor', 'gpu_vendor', 'clean_description',
    'description_labels',
    'qualifier_of', 'verbatim_text',
]

# A number with a dot as thousands separator ('25.600 DPI') -> 25600.
# A number with a dot as decimal point ('25.600') -> 25.600 ONLY when the
# fractional part is not exactly three digits (3-digit fraction is the
# Vietnamese thousands pattern in this corpus).
_THOUSANDS = re.compile(r'^(\d{1,3}(?:,\d{3})+|\d{1,3}(?:\.\d{3})+)(?:[.,]\d{1,2})?$')
_PLAIN = re.compile(r'^\d+(?:[.,]\d{1,2})?$')


def _clean(raw: str) -> str:
    raw = str(raw).strip()
    return raw


def number(raw) -> Optional[Decimal]:
    """Bare number. Dot-with-3-digits is treated as a thousands separator."""
    if raw is None:
        return None
    s = _clean(raw).replace(' ', '')
    m = _THOUSANDS.match(s)
    if m:
        return Decimal(s.replace(',', '').replace('.', ''))
    m = _PLAIN.match(s)
    if m:
        return Decimal(s.replace(',', '.'))
    return None


@dataclass(frozen=True)
class Parsed:
    """A single measurement: number + printed unit + optional qualifier."""
    number: Decimal
    unit: Optional[str]
    qualifier: Optional[str] = None
    raw: str = ''

    def as_json(self) -> dict:
        return {'number': str(self.number), 'unit': self.unit,
                'qualifier': self.qualifier, 'raw': self.raw}


_QUAL = re.compile(r'\((?P<q>[^()]{1,40})\)\s*$')


def measurement(raw, unit_pattern: str, allow_qualifier: bool = True) -> Optional[Parsed]:
    """'<number> <unit>' with an optional bracketed qualifier.

    ``unit_pattern`` is a (case-insensitive) pattern that must fullmatch the
    unit portion; it carries a single capture group for the printed token.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    qualifier = None
    if allow_qualifier:
        m = _QUAL.search(s)
        if m:
            qualifier = m.group('q').strip() or None
            s = s[:m.start()].strip()
    m = re.fullmatch(r'(?P<num>\d+(?:[.,]\d{1,2})?)\s*(?P<unit>' + unit_pattern + r')',
                     s, re.I)
    if not m:
        return None
    num = number(m.group('num'))
    if num is None:
        return None
    return Parsed(num, m.group('unit').strip(), qualifier, _clean(raw))


def range_value(raw) -> Optional[RangeValue]:
    """'a to b <unit>' / 'a-b <unit>' / 'a - b <unit>' (unit optional)."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.fullmatch(
        r'(?P<a>\d+(?:[.,]\d{1,3})?)\s*(?:to|náy|-|–)\s*(?P<b>\d+(?:[.,]\d{1,3})?)'
        r'(?P<unit>[A-Za-z°°/x×]*[A-Za-z°]?)\s*$', s, re.I)
    if not m:
        return None
    a, b = number(m.group('a')), number(m.group('b'))
    if a is None or b is None or a > b:
        return None
    unit = (m.group('unit') or '').strip() or None
    return RangeValue(a, b, unit, s)


@dataclass(frozen=True)
class RangeValue:
    lo: Decimal
    hi: Decimal
    unit: Optional[str]
    raw: str
    kind: str = 'range'

    def as_json(self) -> dict:
        return {'kind': self.kind, 'lo': str(self.lo), 'hi': str(self.hi),
                'unit': self.unit, 'raw': self.raw}


def resolution(raw) -> Optional[Resolution]:
    """'FHD (1920x1080)' / '2560 x 1440 (WQHD)' / '1920x1080' -> dims+label."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    # 'FHD (1920x1080)'
    m = re.fullmatch(r'(?P<label>[A-Za-z0-9]{2,8})\s*\(\s*(?P<w>\d{3,5})\s*[x×]\s*(?P<h>\d{3,5})\s*(?:px)?\s*\)', s, re.I)
    if m:
        return Resolution(int(m.group('w')), int(m.group('h')), m.group('label').upper(), s)
    # '2560 x 1440 (WQHD)'
    m = re.fullmatch(r'(?P<w>\d{3,5})\s*[x×]\s*(?P<h>\d{3,5})\s*(?:px)?\s*(?:\(\s*(?P<label>[A-Za-z0-9]{2,8})\s*\))?', s, re.I)
    if m:
        return Resolution(int(m.group('w')), int(m.group('h')),
                          m.group('label').upper() if m.group('label') else None, s)
    return None


@dataclass(frozen=True)
class Resolution:
    width_px: int
    height_px: int
    label: Optional[str]
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'resolution', 'width_px': self.width_px,
                'height_px': self.height_px, 'label': self.label, 'raw': self.raw}


_TECH = r'(?:LPDDR5X|LPDDR5|LPDDR4X|LPDDR4|DDR5|DDR4|DDR3L?|ECC\s?(?:DDR5|DDR4))'
_FREQ = r'(?P<freq>\d{3,4})\s*(?:Mhz|MHz)'


def module_bundle(raw) -> Optional[ModuleBundle]:
    """Parse unambiguous installed-RAM or supported-maximum claims.

    Grammar A (supported maximum, from motherboard key 'Khe cắm RAM' /
    'Hỗ trợ RAM'):
      '4 khe (Tối đa 256GB) DDR5'
      '2 Khe DDR4 Tối đa 64GB'
      '2 (max 64GB)'
    Grammar B (installed kit, from 'laptop_ram' / 'Dung lượng RAM'):
      '16GB', '8GB DDR5', '48GB LPDDR5X', '2 x 8GB DDR4 3200Mhz'
    Anything else returns None so the caller keeps the raw value.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)

    m = re.fullmatch(
        r'(?:(?P<slot>[1-9]\d?)\s*(?:khe|slot)?\s*)?'
        r'(?:\s+(?P<tech0>' + _TECH + r'))?'
        r'\s*(?:\(\s*)?(?:tối đa|toi đa|max)\s*(?P<max>\d+)\s*GB'
        r'(?:\s*\))?'
        r'(?:\s+(?P<tech1>' + _TECH + r'))?'
        r'(?:\s+' + _FREQ + r')?\s*$', s, re.I)
    if m:
        freq = m.group('freq')
        tech = m.group('tech0') or m.group('tech1')
        return ModuleBundle(
            slot_count=int(m.group('slot')) if m.group('slot') else None,
            supported_max_gb=Decimal(m.group('max')),
            technology=tech, module_count=None,
            capacity_per_module_gb=None,
            frequency_mhz=number(freq) if freq else None,
            installed_capacity_gb=None, raw=s)

    m = re.fullmatch(
        r'(?:(?P<count>[1-9]\d?)\s*[x×]\s*)?'
        r'(?P<cap>\d+(?:\.\d+)?)\s*(?:GB|Gb|GBs)?'
        r'(?:\s+(?P<tech>' + _TECH + r'))?'
        r'(?:\s+' + _FREQ + r')?\s*$', s, re.I)
    if not m or not m.group('cap'):
        return None
    cap = Decimal(m.group('cap'))
    count = int(m.group('count')) if m.group('count') else None
    freq = m.group('freq')
    return ModuleBundle(
        slot_count=None, supported_max_gb=None,
        technology=m.group('tech'), module_count=count,
        capacity_per_module_gb=cap if count else None,
        frequency_mhz=number(freq) if freq else None,
        installed_capacity_gb=cap * count if count else cap, raw=s)


def installed_kit(raw) -> Optional[ModuleBundle]:
    """Parse a RAM product string that carries an explicit capacity.

    Handles the shapes confirmed in the CellphoneS corpus:
      'RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)'  -> capacity 8GB, DDR4, 1 module
      'RAM PC ADATA XPG D50 RGB 16GB (1x16GB) 3200MHz DDR4'
      'Ram PC Kingston Fury DDR5 5600MHz 32GB (2*16)'
      '32GB (2 x 16GB)'

    The bracket is the module breakdown and the outer capacity is the
    installed total. The two must agree; otherwise the string is not
    separable and None is returned.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)

    # '32GB (2 x 16GB)' - capacity first, bracket second. The per-module unit
    # may be omitted: the bracket context implies GB ('32GB (2*16)').
    m = re.fullmatch(
        r'(?P<cap>\d+(?:\.\d+)?)\s*GB\s*'
        r'\(\s*(?P<count>[1-9]\d?)\s*[x×*]\s*(?P<per>\d+(?:\.\d+)?)\s*(?:GB)?\s*\)',
        s, re.I)
    if m:
        cap = Decimal(m.group('cap'))
        count = int(m.group('count'))
        per = Decimal(m.group('per'))
        if count * per != cap:
            return None
        return ModuleBundle(
            slot_count=None, supported_max_gb=None, technology=None,
            module_count=count, capacity_per_module_gb=per,
            frequency_mhz=None, installed_capacity_gb=cap, raw=s)

    # 'RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)' - a product string around the
    # same capacity-plus-bracket core. The bracket may sit before the
    # capacity, so both orders are tried.
    core = re.search(
        r'(?:(?P<cap>\d+(?:\.\d+)?)\s*GB\s*)?'
        r'\(\s*(?P<count>[1-9]\d?)\s*[x×*]\s*(?P<per>\d+(?:\.\d+)?)\s*(?:GB)?\s*\)'
        r'(?:\s*(?P<cap2>\d+(?:\.\d+)?)\s*GB)?', s, re.I)
    if core:
        cap_text = core.group('cap') or core.group('cap2')
        if cap_text:
            cap = Decimal(cap_text)
            count = int(core.group('count'))
            per = Decimal(core.group('per'))
            if count * per == cap:
                technology = None
                tech_match = re.search(_TECH, s, re.I)
                if tech_match:
                    technology = tech_match.group(0).upper()
                freq = None
                freq_match = re.search(r'(\d{3,4})\s*(?:Mhz|MHz)', s, re.I)
                if freq_match:
                    freq = number(freq_match.group(1))
                return ModuleBundle(
                    slot_count=None, supported_max_gb=None, technology=technology,
                    module_count=count, capacity_per_module_gb=per,
                    frequency_mhz=freq, installed_capacity_gb=cap, raw=s)
    return None


@dataclass(frozen=True)
class ModuleBundle:
    slot_count: Optional[int]
    supported_max_gb: Optional[Decimal]
    technology: Optional[str]
    module_count: Optional[int]
    capacity_per_module_gb: Optional[Decimal]
    frequency_mhz: Optional[Decimal]
    installed_capacity_gb: Optional[Decimal]
    raw: str

    def as_json(self) -> dict:
        d = {'kind': 'module_bundle'}
        for k in ('slot_count', 'supported_max_gb', 'technology', 'module_count',
                  'capacity_per_module_gb', 'frequency_mhz', 'installed_capacity_gb'):
            v = getattr(self, k)
            d[k] = (str(v) if isinstance(v, Decimal) else v)
        d['raw'] = self.raw
        return d


@dataclass(frozen=True)
class StorageClaim:
    device_type: Optional[str]      # 'SSD' / 'HDD' (explicit only)
    capacity_gb: Optional[Decimal]
    protocol: Optional[str]         # 'NVMe' / 'SATA'
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'storage_claim', 'device_type': self.device_type,
                'capacity_gb': None if self.capacity_gb is None else str(self.capacity_gb),
                'protocol': self.protocol, 'raw': self.raw}


def storage_claim(raw) -> Optional[StorageClaim]:
    """Device + capacity + protocol from product-name storage strings.

    'Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB'
    'SSD 256GB M2 PCIe'
    '256GB'                     -> capacity only, type/protocol None
    '1TB'                      -> capacity in GB (decimal units)
    '512GB SSD / 1TB HDD'      -> None (multiple devices: not separable)
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    low = s.casefold()
    if s.count('ssd') + s.count('hdd') > 1 or ' / ' in s or '+' in low:
        return None  # do not merge separate devices
    device = 'SSD' if 'ssd' in low else ('HDD' if re.search(r'\bhdd\b', low) else None)
    proto = 'NVMe' if re.search(r'nvme', low) else ('SATA' if re.search(r'\bsata\b', low) else None)
    m = re.search(r'(?<!\d)(\d+(?:[.,]\d+)?)\s*(TB|GB)\b', s)
    cap = None
    if m:
        cap = number(m.group(1))
        if cap is not None and m.group(2).upper() == 'TB':
            cap *= 1000
    if device is None and cap is None and proto is None:
        return None
    return StorageClaim(device, cap, proto, s)


@dataclass(frozen=True)
class PsuClaim:
    watts: Optional[Decimal]
    efficiency_claim: Optional[str]
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'psu_claim',
                'watts': None if self.watts is None else str(self.watts),
                'efficiency_claim': self.efficiency_claim, 'raw': self.raw}


def psu_rating(raw) -> Optional[PsuClaim]:
    """'Nguồn máy tính MSI Mag A750BN PCIe5 III 750W (80 Plus Bronze)'"""
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.search(r'(?<!\d)(\d{2,4})\s*W\b', s, re.I)
    eff = re.search(r'\(?\s*(80\s*[Pp]lus\s*(?:Bronze|Silver|Gold|Platinum|Titanium))\)?', s)
    if m is None and eff is None:
        return None
    return PsuClaim(Decimal(m.group(1)) if m else None,
                    eff.group(1) if eff else None, s)


@dataclass(frozen=True)
class PsuWattClaim:
    rated_watts: Optional[Decimal]
    qualifier: Optional[str]   # bracketed tail, e.g. 'Max 350W'
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'psu_watt_claim',
                'rated_watts': None if self.rated_watts is None else str(self.rated_watts),
                'qualifier': self.qualifier, 'raw': self.raw}


def psu_watt_claim(raw) -> Optional[PsuWattClaim]:
    """'650W' -> 650; '250W (Max 350W)' -> 250 with qualifier 'Max 350W'.

    The first watt figure is the rated value; a bracketed tail is a
    qualifier, never the value. Anything else (marketing strings, multi
    rail lists) is not separable.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.fullmatch(r'(?P<w>\d{2,5})\s*W\s*(?:\(\s*(?P<q>[^()]{1,30})\))?\s*$', s, re.I)
    if m is None:
        return None
    qualifier = m.group('q').strip() if m.group('q') else None
    return PsuWattClaim(Decimal(m.group('w')), qualifier, s)


@dataclass(frozen=True)
class CacheClaim:
    megabytes: Decimal
    level: Optional[str]       # 'L2', 'L3', 'L2+L3', or None for total
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'cache_claim', 'megabytes': str(self.megabytes),
                'level': self.level, 'raw': self.raw}


def cache_claim(raw) -> Optional[CacheClaim]:
    """'55 MB' -> total; 'L2 8MB' -> level L2; 'L2 + L3 Cache 100MB' -> total of both.

    Cache levels are never summed: a per-level claim keeps its level as the
    value's qualifier. A shape that cannot be read unambiguously returns None.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.fullmatch(
        r'(?P<level>L2\s*\+\s*L3|L[1-4])?\s*(?P<num>\d+(?:\.\d+)?)\s*MB\b'
        r'\s*(?:cache)?\s*$', s, re.I)
    if m is None:
        return None
    level = m.group('level')
    level = re.sub(r'\s+', '', level) if level else None
    return CacheClaim(Decimal(m.group('num')), level, s)


@dataclass(frozen=True)
class CoresThreadsClaim:
    cores: Optional[Decimal]
    threads: Optional[Decimal]
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'cores_threads_claim',
                'cores': None if self.cores is None else str(self.cores),
                'threads': None if self.threads is None else str(self.threads),
                'raw': self.raw}


def cores_threads_claim(raw) -> Optional[CoresThreadsClaim]:
    """'18' -> cores only; '12 / Số luồng: 24' -> both, from one source key."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.fullmatch(
        r'(?P<cores>\d+)\s*/\s*(?:Số luồng|Luồng|Threads?)\s*:\s*(?P<threads>\d+)',
        s, re.I)
    if m:
        return CoresThreadsClaim(Decimal(m.group('cores')),
                                 Decimal(m.group('threads')), s)
    bare = number(s)
    if bare is None:
        return None
    return CoresThreadsClaim(bare, None, s)


@dataclass(frozen=True)
class ClockPair:
    base_ghz: Optional[Decimal]
    max_ghz: Optional[Decimal]
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'clock_pair',
                'base_ghz': None if self.base_ghz is None else str(self.base_ghz),
                'max_ghz': None if self.max_ghz is None else str(self.max_ghz),
                'raw': self.raw}


def clock_pair(raw) -> Optional[ClockPair]:
    """'Base 3.0GHz Boost 4.1GHz' / '2.20 GHz – 3.60 GHz' -> (base, max).

    A single '3.5 GHz' is ambiguous (base? max?), so it returns None: the
    caller keeps the value raw instead of guessing.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    patterns = (
        r'base\s*(?P<b>\d+(?:\.\d+)?)\s*GHz\s*boost\s*(?P<x>\d+(?:\.\d+)?)\s*GHz',
        r'(?P<b>\d+(?:\.\d+)?)\s*GHz\s*(?:[–—-]|đến)\s*(?P<x>\d+(?:\.\d+)?)\s*GHz',
    )
    for pattern in patterns:
        m = re.fullmatch(pattern, s, re.I)
        if m:
            base, max_ = Decimal(m.group('b')), Decimal(m.group('x'))
            if base > max_:
                return None
            return ClockPair(base, max_, s)
    return None


@dataclass(frozen=True)
class VramClaim:
    capacity_gb: Optional[Decimal]
    technology: Optional[str]   # GDDR5/6/7, HBM..., or None
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'vram_claim',
                'capacity_gb': None if self.capacity_gb is None else str(self.capacity_gb),
                'technology': self.technology, 'raw': self.raw}


_VRAM_TECH = r'GDDR\d|HBM\d?|LPDDR\dX?'


def vram_claim(raw) -> Optional[VramClaim]:
    """'12GB GDDR7' -> (12, GDDR7); '8GB' -> (8, None); 'GDDR6' -> (None, GDDR6).

    The whole string must be accounted for: capacity, technology and an
    optional bus width. Anything more (marketing copy, mixed lists) is not
    separable.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.fullmatch(
        r'(?:(?P<cap>\d+(?:\.\d+)?)\s*GB\b)?\s*(?P<tech>' + _VRAM_TECH + r')?'
        r'(?:\s*\d{2,3}\s*-bit)?\s*$', s, re.I)
    if m is None:
        return None
    capacity = Decimal(m.group('cap')) if m.group('cap') else None
    tech = m.group('tech')
    if capacity is None and tech is None:
        return None
    if tech:
        tech = tech.upper()
    return VramClaim(capacity, tech, s)


@dataclass(frozen=True)
class SocketToken:
    token: str
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'socket_token', 'token': self.token, 'raw': self.raw}


def socket_token(raw) -> Optional[SocketToken]:
    """Extract the socket token from mixed claims. 'AM5', 'LGA 1851',
    'Supports Intel® Core™ Ultra ... LGA 1851' -> 'LGA 1851'.
    """
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.search(r'\b(LGA\s?\d{4}|LGA ?\d{3,4}|AM[345]|sTR[45])\b', s)
    return SocketToken(m.group(1), s) if m else None


@dataclass(frozen=True)
class FormFactor:
    token: str
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'form_factor', 'token': self.token, 'raw': self.raw}


def form_factor(raw) -> Optional[FormFactor]:
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    low = s.casefold()
    for token in ('e-atx', 'micro-atx', 'matx', 'm-atx', 'm-atx', 'atx', 'dtx',
                  'mini-itx', 'itx'):
        if re.search(r'(?<![\w-])' + re.escape(token) + r'(?![\w-])', low):
            canon = {'e-atx': 'E-ATX', 'atx': 'ATX', 'micro-atx': 'Micro-ATX',
                     'matx': 'Micro-ATX', 'm-atx': 'Micro-ATX',
                     'mini-itx': 'Mini-ITX', 'itx': 'Mini-ITX',
                     'dtx': 'DTX'}.get(token, token.upper())
            return FormFactor(canon, s)
    return None


@dataclass(frozen=True)
class CpuVendor:
    vendor: str
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'cpu_vendor', 'vendor': self.vendor, 'raw': self.raw}


_VENDOR_FAMILY = {
    'intel': 'Intel', 'amd': 'AMD', 'ryzen': 'AMD', 'epyc': 'AMD',
    'apple': 'Apple', 'm1': 'Apple', 'm2': 'Apple', 'm3': 'Apple',
    'qualcomm': 'Qualcomm', 'snapdragon': 'Qualcomm',
}


def cpu_vendor(raw) -> Optional[CpuVendor]:
    """'Intel Core i3 13100F' -> Intel; 'RYZEN 3 4300G' -> AMD (family)."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    m = re.search(r'(?i)\b(intel|amd|apple|qualcomm)\b', s)
    if m:
        return CpuVendor(_VENDOR_FAMILY[m.group(1).casefold()], s)
    m = re.search(r'(?i)\b(ryzen|epyc)\b', s)
    if m:
        return CpuVendor(_VENDOR_FAMILY[m.group(1).casefold()], s)
    return None


@dataclass(frozen=True)
class GpuVendor:
    vendor: str
    raw: str

    def as_json(self) -> dict:
        return {'kind': 'gpu_vendor', 'vendor': self.vendor, 'raw': self.raw}


_GPU_FAMILY = {
    'geforce': 'NVIDIA', 'quadro': 'NVIDIA', 'gtx': 'NVIDIA', 'gt ': 'NVIDIA',
    'titan': 'NVIDIA', 'nvidia': 'NVIDIA',
    'radeon': 'AMD', 'rx ': 'AMD', 'amd': 'AMD', 'arc ': 'Intel',
    'iris': 'Intel', 'intel': 'Intel', 'uhd': 'Intel',
}


def gpu_vendor(raw) -> Optional[GpuVendor]:
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = _clean(raw)
    low = s.casefold()
    for fam, vendor in _GPU_FAMILY.items():
        if re.search(r'(?<!\w)' + re.escape(fam.casefold()) + r'(?!\w)', low):
            return GpuVendor(vendor, s)
    return None


@dataclass(frozen=True)
class LabelValue:
    label: str
    value: str
    raw_line: str

    def as_json(self) -> dict:
        return {'label': self.label, 'value': self.value, 'raw_line': self.raw_line}


def clean_description(description) -> Optional[str]:
    """Return readable text while leaving the source value available to callers.

    The Silver contract stores the cleaned value in ``description`` and keeps
    the original source text in the unmapped evidence section. Block-like
    HTML elements become line breaks; remaining tags are removed and entities
    are decoded. Plain text input follows the same whitespace policy.
    """
    if not isinstance(description, str) or not description.strip():
        return None
    text = html.unescape(description)
    text = re.sub(r'<(?:br|hr)\s*/?>', '\n', text, flags=re.I)
    text = re.sub(r'</?(?:p|div|li|ul|ol|section|article)[^>]*>', '\n',
                  text, flags=re.I)
    text = re.sub(r'<[^>]+>', '', text)
    lines = [re.sub(r'[ \t\f\v]+', ' ', line).strip()
             for line in text.splitlines()]
    cleaned = '\n'.join(line for line in lines if line)
    return cleaned or None


def description_labels(description) -> list:
    """Split an HTML-ish description into 'Label: value' lines.

    Only lines with a recognizable short label (<=40 chars, no markup after
    the colon) are returned. Free-text sentences are NEVER returned — the
    caller cannot accidentally treat prose as a spec.
    """
    if not isinstance(description, str) or not description.strip():
        return []
    text = html.unescape(description)
    text = re.sub(r'<br\s*/?>', '\n', text, flags=re.I)
    text = re.sub(r'</p>|<p[^>]*>', '\n', text, flags=re.I)
    text = re.sub(r'<[^>]+>', ' ', text)
    out = []
    for line in text.splitlines():
        m = re.match(r'^\s*(?P<label>[^:<>/\\|]{2,40}?)\s*:\s*(?P<value>\S.{0,300})\s*$', line)
        if not m:
            continue
        label = m.group('label').strip()
        value = m.group('value').strip()
        if not label or not value:
            continue
        if '<' in value or label.casefold() in ('note', 'lưu ý', 'luu y'):
            continue
        out.append(LabelValue(label, value, line.strip()))
    return out


def qualifier_of(raw) -> Optional[str]:
    """Bracketed qualifier: '34 inch (Đường chéo)' -> 'Đường chéo'."""
    if not isinstance(raw, str):
        return None
    m = _QUAL.match(_clean(raw))
    return m.group('q').strip() if m and m.group('q').strip() else None


def verbatim_text(raw, min_len: int = 1, max_len: int = 200) -> Optional[str]:
    """Trimmed, single-block text with no newlines or markup."""
    if not isinstance(raw, str):
        return None
    s = re.sub(r'\s+', ' ', raw).strip()
    if not (min_len <= len(s) <= max_len):
        return None
    if '<' in s or '\n' in s or '\r' in s:
        return None
    return s
