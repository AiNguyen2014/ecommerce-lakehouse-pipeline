"""Phúc Anh - networking devices (MVP).

P1 attributes in scope: network speed, port count and PoE capability, plus
the connectivity description.

Subtype gating
--------------
The ``networking_devices`` category mixes routers, switches, access points,
adapters and cables. The four ``network.*`` attributes are scoped by the
dictionary to routers, network_switches, access_points and nas_devices, so
they only fire for those subcategories. A switch value is therefore never
applied to a router or to a network adapter.

Conflicting claims
-------------------
``Tốc độ LAN`` is stated once per record, but a record can carry both
``Số cổng`` and ``Switch POE`` port counts. These are different claims about
different port groups, so each keeps its own raw path and provenance; the
quality report flags the overlap rather than picking one.

Verbatim strings
----------------
``network.lan_speed``, ``network.poe_capabilities`` and
``network.wifi_bands`` are string attributes in the dictionary. They keep the
source wording verbatim; only marketing text that carries no band or
standard statement is left unresolved.
"""
from __future__ import annotations

from ..common import provenance
from ..common.mapping_support import emit, emit_text, is_blank, raw_value_at
from ..common.value_parser import measurement

LAN_SPEED_KEYS = ('Tốc độ LAN',)
PORT_COUNT_KEYS = ('Số cổng',)
POE_KEYS = ('Switch POE', 'Switch PoE', 'POE')
WIFI_BANDS_KEYS = ('Băng tần Wifi', 'Băng tần Wi-Fi')
CONNECTIVITY_KEYS = ('Cổng kết nối', 'Cổng giao tiếp')
BRAND_KEYS = ('Thương hiệu', 'Hãng sản xuất')

# The subcategories the dictionary allows the network.* attributes for.
NETWORK_SUBCATEGORIES = ('routers', 'network_switches', 'access_points',
                          'nas_devices')

# Wi-Fi band/standard statements confirmed in the corpus. Marketing copy that
# only states an aggregate speed is not a band claim and stays raw.
_WIFI_BAND_PATTERN = (
    r'(?:2[.,]4\s*GHz|5\s*GHz|6\s*GHz|802\.1[1abn]|Wi-?Fi\s*\d|Chuẩn\s*(?:AC|AX|BE|N))'
)


def _first_value(specifications, keys):
    for key in keys:
        value = raw_value_at(specifications, key)
        if not is_blank(value):
            return key, value
    return None, None


def _emit_lan_speed(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, LAN_SPEED_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    emit_text(result, dictionary, attribute_id='network.lan_speed',
              raw_value=raw, raw_path=raw_path,
              mapping_id='pa_network_lan_speed', subcategory=subcategory,
              method=provenance.METHOD_ALIAS,
              basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_port_count(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, PORT_COUNT_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    parsed = measurement(raw, r'Cổng|cổng|ports?', allow_qualifier=False)
    if parsed is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_port_count')
        return
    emit(result, dictionary, attribute_id='network.port_count',
         value=parsed.number, unit='count', raw_value=raw, raw_path=raw_path,
         mapping_id='pa_network_port_count', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit=parsed.unit)


def _emit_poe(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, POE_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    if not isinstance(raw, str):
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_poe_statement')
        return
    text = raw.strip()
    if not text:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_poe_statement')
        return
    # 'Không tích hợp' is an explicit absence claim, which is a real claim
    # and distinct from a missing value.
    emit(result, dictionary, attribute_id='network.poe_capabilities',
         value=text, unit=None, raw_value=raw, raw_path=raw_path,
         mapping_id='pa_network_poe', subcategory=subcategory,
         method=provenance.METHOD_ALIAS,
         basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_wifi_bands(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, WIFI_BANDS_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    if not isinstance(raw, str):
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_band_statement')
        return
    text = raw.strip()
    if not text:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_band_statement')
        return
    lowered = text.casefold()
    if 'không tích hợp' in lowered:
        emit(result, dictionary, attribute_id='network.wifi_bands',
             value=text, unit=None, raw_value=raw, raw_path=raw_path,
             mapping_id='pa_network_wifi_bands', subcategory=subcategory,
             method=provenance.METHOD_ALIAS,
             basis=provenance.BASIS_EXPLICIT_FIELD)
        return
    # A bare aggregate speed ('300Mbps', 'AC1200Mbps') is a throughput claim,
    # not a band statement: the dictionary forbids deriving bands from it.
    import re
    if not re.search(_WIFI_BAND_PATTERN, text, re.I):
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:aggregate_speed_is_not_a_band')
        return
    emit(result, dictionary, attribute_id='network.wifi_bands', value=text,
         unit=None, raw_value=raw, raw_path=raw_path,
         mapping_id='pa_network_wifi_bands', subcategory=subcategory,
         method=provenance.METHOD_ALIAS,
         basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_connectivity(result, dictionary, specifications, subcategory):
    for key in CONNECTIVITY_KEYS:
        raw = raw_value_at(specifications, key)
        if is_blank(raw):
            continue
        raw_path = '/specifications/%s' % key
        emit_text(result, dictionary, attribute_id='connectivity.interfaces',
                  raw_value=raw, raw_path=raw_path,
                  mapping_id='pa_network_connectivity', subcategory=subcategory,
                  method=provenance.METHOD_ALIAS,
                  basis=provenance.BASIS_EXPLICIT_FIELD, max_length=300)


def _emit_brand(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, BRAND_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    if isinstance(raw, str):
        emit(result, dictionary, attribute_id='manufacturer.brand',
             value=raw.strip(), unit=None, raw_value=raw, raw_path=raw_path,
             mapping_id='pa_network_brand', subcategory=subcategory,
             method=provenance.METHOD_ALIAS,
             basis=provenance.BASIS_EXPLICIT_FIELD)


def normalize_networking_devices(record, result, dictionary):
    """Normalize one Phúc Anh networking record."""
    specifications = record.get('specifications')
    subcategory = result.subtype.get('subcategory')

    if specifications is None:
        result.add_unresolved(raw_path='/specifications', raw_value=None,
                              reason='specifications:null')
        return
    if not isinstance(specifications, dict):
        result.add_rejected(raw_path='/specifications', raw_value=specifications,
                            reason='specifications:invalid_type')
        return

    # Connectivity and brand are safe universal claims, including for
    # adapters and cables whose subtype-specific network attributes are not
    # applicable.
    _emit_connectivity(result, dictionary, specifications, subcategory)
    _emit_brand(result, dictionary, specifications, subcategory)

    if subcategory not in NETWORK_SUBCATEGORIES:
        # The category mixes routers, switches, adapters and cables. Only the
        # four network subcategories may carry the network.* attributes.
        result.add_unresolved(raw_path='/specifications', raw_value=specifications,
                              reason='subtype:not_a_network_device')
        return

    _emit_lan_speed(result, dictionary, specifications, subcategory)
    _emit_port_count(result, dictionary, specifications, subcategory)
    _emit_poe(result, dictionary, specifications, subcategory)
    _emit_wifi_bands(result, dictionary, specifications, subcategory)
