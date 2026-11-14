"""Hoàng Hà Mobile - computer monitors (MVP).

P1 attributes handled here are the four monitor attributes the approved MVP
scope names: screen size, resolution, refresh rate and panel.

Everything the source states in a different shape stays raw:
- a refresh *range* ('48 to 300Hz') is not collapsed to one number;
- a response time with a measurement basis ('0.5ms (GtG, Min.)') keeps its
  qualifier but is not emitted as a bare scalar without it;
- aspect ratio, contrast ratio and viewing angle have no canonical attribute
  in the current dictionary and stay raw.

The source uses several key spellings for the same concept (confirmed in the
Phase 2 survey), so each rule lists the confirmed alias set.
"""
from __future__ import annotations

import re
from decimal import Decimal

from ..common import provenance
from ..common import unit_normalizer
from ..common.mapping_support import emit, emit_text, is_blank, raw_value_at
from ..common.value_parser import measurement, range_value, resolution

# Confirmed alias sets (Phase 2 survey, hoanghamobile/computer_monitors).
SIZE_KEYS = ('Kích thước màn hình', 'Kích thước')
RESOLUTION_KEYS = ('Độ phân giải', 'Độ phân giải màn hình')
REFRESH_KEYS = ('Tần số quét', 'Tần số quét màn hình')
PANEL_KEYS = ('Tấm nền', 'Công nghệ tấm nền')
BRIGHTNESS_KEYS = ('Độ sáng',)
RESPONSE_KEYS = ('Thời gian phản hồi',)
ASPECT_KEYS = ('Tỷ lệ khung hình', 'Tỉ lệ khung hình', 'Tỉ lệ màn hình')
COLOR_KEYS = ('Khả năng hiển thị màu sắc', 'Độ phủ màu')
CONNECTIVITY_KEYS = ('Cổng kết nối',)
WEIGHT_KEYS = ('Trọng lượng', 'Trọng lượng sản phẩm')
BRAND_KEYS = ('Thương hiệu', 'Hãng sản xuất')
MODEL_KEYS = ('Tên sản phẩm', 'Model', 'Mã sản phẩm')

# Panel technologies confirmed in the corpus. 'Fast IPS' is a compound: the
# technology is IPS and 'Fast' is a qualifier, so it is not emitted verbatim.
_PANEL_TECHNOLOGIES = ('IPS', 'VA', 'TN', 'OLED')

# Source keys that carry no technical claim for monitors.
_NON_SPEC_KEYS = ('Hạng mục', 'Phiên bản', 'Sản phẩm', 'Đặc điểm', 'Màu sắc')


def _first_value(specifications, keys):
    """Return ``(key, value)`` for the first alias that carries a real value."""
    for key in keys:
        value = raw_value_at(specifications, key)
        if not is_blank(value):
            return key, value
    return None, None


def _emit_size(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, SIZE_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    parsed = measurement(raw, r'inch|inches|"|”', allow_qualifier=False)
    if parsed is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_bare_screen_size')
        return
    normalized = unit_normalizer.normalize(parsed.number, 'inch', 'inch')
    if normalized is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='unit:unknown')
        return
    value, unit, original_unit = normalized
    emit(result, dictionary, attribute_id='display.size_inches', value=value,
         unit=unit, raw_value=raw, raw_path=raw_path,
         mapping_id='hh_monitors_screen_size', subcategory=subcategory,
         method=provenance.METHOD_ALIAS,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit=original_unit)


def _emit_resolution(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, RESOLUTION_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    parsed = resolution(raw)
    if parsed is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_resolution_pair')
        return
    # The width and height describe the same panel, so they share a
    # relationship id (the engine derives it from the same raw_path).
    emit(result, dictionary, attribute_id='display.resolution_width_px',
         value=parsed.width_px, unit='pixel', raw_value=raw, raw_path=raw_path,
         mapping_id='hh_monitors_resolution', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit='pixel')
    emit(result, dictionary, attribute_id='display.resolution_height_px',
         value=parsed.height_px, unit='pixel', raw_value=raw, raw_path=raw_path,
         mapping_id='hh_monitors_resolution', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit='pixel')
    if parsed.label:
        emit(result, dictionary, attribute_id='display.resolution_label',
             value=parsed.label, unit=None, raw_value=raw, raw_path=raw_path,
             mapping_id='hh_monitors_resolution', subcategory=subcategory,
             method=provenance.METHOD_REGEX,
             basis=provenance.BASIS_DECLARED_UNIT)


def _emit_refresh(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, REFRESH_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    parsed = measurement(raw, r'Hz', allow_qualifier=False)
    if parsed is not None:
        normalized = unit_normalizer.normalize(parsed.number, 'Hz', 'Hz')
        if normalized is not None:
            value, unit, original_unit = normalized
            emit(result, dictionary, attribute_id='display.refresh_rate_hz',
                 value=value, unit=unit, raw_value=raw, raw_path=raw_path,
                 mapping_id='hh_monitors_refresh_rate', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_DECLARED_UNIT,
                 original_unit=original_unit)
            return
    # A range is a real claim, but the current dictionary has no pair of
    # min/max attributes, so it stays raw rather than being collapsed.
    as_range = range_value(raw)
    if as_range is not None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:range_not_representable_in_dictionary')
        return
    result.add_unresolved(raw_path=raw_path, raw_value=raw,
                          reason='value:not_a_refresh_rate')


def _emit_panel(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, PANEL_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    if not isinstance(raw, str):
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_panel_name')
        return
    text = raw.strip()
    upper = text.upper()
    for technology in _PANEL_TECHNOLOGIES:
        if upper == technology:
            emit(result, dictionary, attribute_id='display.panel',
                 value=technology, unit=None, raw_value=raw, raw_path=raw_path,
                 mapping_id='hh_monitors_panel', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_EXPLICIT_FIELD)
            return
        # 'Fast IPS' -> panel IPS with the marketing qualifier preserved.
        if upper.endswith(' ' + technology) and len(upper) > len(technology) + 1:
            qualifier = text[:len(text) - len(technology)].strip()
            emit(result, dictionary, attribute_id='display.panel',
                 value=technology, unit=None, raw_value=raw, raw_path=raw_path,
                 mapping_id='hh_monitors_panel', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_EXPLICIT_FIELD, qualifier=qualifier)
            return
    result.add_unresolved(raw_path=raw_path, raw_value=raw,
                          reason='value:unknown_panel_technology')


def _emit_measurement(result, dictionary, specifications, subcategory, keys,
                      *, attribute_id, unit_pattern, canonical_unit,
                      mapping_id, reason):
    key, raw = _first_value(specifications, keys)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    parsed = measurement(raw, unit_pattern)
    if parsed is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw, reason=reason)
        return
    normalized = unit_normalizer.normalize(
        parsed.number, parsed.unit, canonical_unit)
    if normalized is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='unit:unknown')
        return
    value, unit, original_unit = normalized
    emit(result, dictionary, attribute_id=attribute_id, value=value,
         unit=unit, raw_value=raw, raw_path=raw_path, mapping_id=mapping_id,
         subcategory=subcategory, method=provenance.METHOD_ALIAS,
         basis=provenance.BASIS_DECLARED_UNIT,
         qualifier=parsed.qualifier, original_unit=original_unit)


def _emit_text_alias(result, dictionary, specifications, subcategory, keys,
                     *, attribute_id, mapping_id, max_length=200):
    key, raw = _first_value(specifications, keys)
    if key is None:
        return
    emit_text(result, dictionary, attribute_id=attribute_id, raw_value=raw,
              raw_path='/specifications/%s' % key, mapping_id=mapping_id,
              subcategory=subcategory, method=provenance.METHOD_ALIAS,
              basis=provenance.BASIS_EXPLICIT_FIELD, max_length=max_length)


def _emit_color_gamut(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, COLOR_KEYS)
    if key is None or not isinstance(raw, str):
        return
    raw_path = '/specifications/%s' % key
    match = re.fullmatch(
        r'\s*(?P<standard>sRGB|DCI-P3|Adobe RGB|NTSC)\s*'
        r'(?P<coverage>\d+(?:[.,]\d+)?)\s*%\s*'
        r'|\s*(?P<coverage2>\d+(?:[.,]\d+)?)\s*%\s*'
        r'(?P<standard2>sRGB|DCI-P3|Adobe RGB|NTSC)\s*',
        raw, re.I)
    if match is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_color_gamut_claim')
        return
    standard = match.group('standard') or match.group('standard2')
    coverage = match.group('coverage') or match.group('coverage2')
    coverage_value = Decimal(coverage.replace(',', '.'))
    if coverage_value > 100:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:color_gamut_out_of_range')
        return
    emit(result, dictionary, attribute_id='display.color_gamut_standard',
         value=standard, unit=None, raw_value=raw, raw_path=raw_path,
         mapping_id='hh_monitors_color_gamut', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_DECLARED_UNIT)
    emit(result, dictionary, attribute_id='display.color_gamut_coverage_percent',
         value=coverage_value, unit='percent', raw_value=raw,
         raw_path=raw_path, mapping_id='hh_monitors_color_gamut',
         subcategory=subcategory, method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit='percent')


def _emit_extended_monitor_attributes(result, dictionary, specifications,
                                      subcategory):
    _emit_measurement(
        result, dictionary, specifications, subcategory, BRIGHTNESS_KEYS,
        attribute_id='display.brightness', unit_pattern=r'Nits|cd/m(?:²|2)',
        canonical_unit='cd/m2', mapping_id='hh_monitors_brightness',
        reason='value:not_a_brightness')
    _emit_measurement(
        result, dictionary, specifications, subcategory, RESPONSE_KEYS,
        attribute_id='display.response_time', unit_pattern=r'ms',
        canonical_unit='ms', mapping_id='hh_monitors_response_time',
        reason='value:not_a_response_time')
    _emit_text_alias(
        result, dictionary, specifications, subcategory, ASPECT_KEYS,
        attribute_id='display.aspect_ratio', mapping_id='hh_monitors_aspect_ratio')
    _emit_text_alias(
        result, dictionary, specifications, subcategory, CONNECTIVITY_KEYS,
        attribute_id='connectivity.interfaces',
        mapping_id='hh_monitors_connectivity', max_length=300)
    _emit_measurement(
        result, dictionary, specifications, subcategory, WEIGHT_KEYS,
        attribute_id='physical.weight', unit_pattern=r'kg|g|gram|gam',
        canonical_unit='kg', mapping_id='hh_monitors_weight',
        reason='value:not_a_weight')
    _emit_color_gamut(result, dictionary, specifications, subcategory)


def _emit_brand_and_model(result, dictionary, specifications, subcategory,
                           record):
    key, raw = _first_value(specifications, BRAND_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        text = raw.strip() if isinstance(raw, str) else None
        if text:
            emit(result, dictionary, attribute_id='manufacturer.brand',
                 value=text, unit=None, raw_value=raw, raw_path=raw_path,
                 mapping_id='hh_monitors_brand', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_EXPLICIT_FIELD)
    key, raw = _first_value(specifications, MODEL_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        emit_text(result, dictionary, attribute_id='product.model',
                  raw_value=raw, raw_path=raw_path,
                  mapping_id='hh_monitors_model', subcategory=subcategory,
                  method=provenance.METHOD_ALIAS,
                  basis=provenance.BASIS_EXPLICIT_FIELD)


def normalize_computer_monitors(record, result, dictionary):
    """Normalize one Hoàng Hà Mobile monitor record."""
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

    if subcategory != 'monitors':
        # The subtype gate keeps monitor rules off other product types.
        result.add_unresolved(raw_path='/specifications',
                              raw_value=specifications,
                              reason='subtype:not_monitors')
        return

    _emit_size(result, dictionary, specifications, subcategory)
    _emit_resolution(result, dictionary, specifications, subcategory)
    _emit_refresh(result, dictionary, specifications, subcategory)
    _emit_panel(result, dictionary, specifications, subcategory)
    _emit_extended_monitor_attributes(result, dictionary, specifications,
                                      subcategory)
    _emit_brand_and_model(result, dictionary, specifications, subcategory, record)
