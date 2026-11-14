"""Phong Vũ - PC components (MVP).

This source stores almost nothing in the ``specifications`` map; the
technical claims sit in the HTML ``description`` as ``Label: value`` lines.
Only the label shapes that are simple and map to a canonical attribute are
handled here. A general HTML parser is deliberately NOT built (MVP scope):
anything that cannot be read as a clean ``Label: value`` line is left raw.

Attributes handled
------------------
- ``DPI tối đa`` / ``Độ phân giải DPI tối đa`` -> ``mouse.sensor_dpi``
- ``Trọng lượng`` -> ``physical.weight``
- ``Kích thước`` -> ``physical.dimensions``
- ``Kết nối`` / ``Kết nối chuột`` / ``Kiểu kết nối`` -> ``connectivity.wireless``
- ``Số nút bấm`` -> ``mouse.button_count`` when the record is a mouse

Deferred
--------
- ``Pin`` / ``Dung lượng pin`` stays raw because the source reports mAh
  without a verified voltage and the canonical battery field is Wh.
- ``Cảm biến``, ``Phím chức năng``, ``Màu sắc`` remain raw because there is
  no approved canonical attribute for them.

Subtype gating
--------------
DPI is a mouse attribute, so it only fires when the record resolves to the
``mice`` subtype. Weight and dimensions apply to every subtype.
"""
from __future__ import annotations

import re

from ..common import provenance
from ..common.mapping_support import emit, emit_text, raw_value_at
from ..common.unit_normalizer import normalize
from ..common.value_parser import description_labels, number


def _description_lines(description) -> list:
    """Split an HTML description into ``(label, value, raw_line)`` triples.

    The shared parser in ``value_parser`` does this work: it splits on
    ``<br>`` and paragraph tags, drops free-text prose and refuses values that
    still contain markup. A line with no colon is not a claim and is never
    guessed.
    """
    return [(item.label, item.value, item.raw_line)
            for item in description_labels(description)]


def _find_label(lines, aliases):
    """Return the first ``(label, value, raw_line)`` whose label matches."""
    wanted = {a.casefold() for a in aliases}
    for label, value, raw_line in lines:
        if label.casefold() in wanted:
            return label, value, raw_line
    return None, None, None


def _emit_dpi(result, dictionary, lines, subcategory):
    if subcategory != 'mice':
        return
    label, value, raw_line = _find_label(
        lines, ('DPI tối đa', 'Độ phân giải DPI tối đa', 'DPI'))
    if label is None:
        return
    raw_path = '/description/%s' % label
    # Values look like '2400DPI', '7200dpi', '30000' - the leading number is
    # the DPI figure; a trailing unit word does not change it.
    match = re.search(r'\d+(?:[.,]\d+)?', value)
    if match is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw_line,
                              reason='value:not_a_dpi')
        return
    parsed = number(match.group(0))
    if parsed is None:
        result.add_unresolved(raw_path=raw_path, raw_value=value,
                              reason='value:not_a_dpi')
        return
    emit(result, dictionary, attribute_id='mouse.sensor_dpi', value=parsed,
         unit='dpi', raw_value=value, raw_path=raw_path,
         mapping_id='pv_mouse_dpi', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_KEY_ROLE, original_unit='dpi')


def _emit_button_count(result, dictionary, lines, subcategory):
    if subcategory != 'mice':
        return
    label, value, raw_line = _find_label(
        lines, ('Số nút bấm', 'Số nút', 'Số nút nhấn'))
    if label is None:
        return
    raw_path = '/description/%s' % label
    parsed = number(value)
    if parsed is None or parsed != parsed.to_integral_value():
        result.add_unresolved(raw_path=raw_path, raw_value=raw_line,
                              reason='value:not_an_integer_button_count')
        return
    emit(result, dictionary, attribute_id='mouse.button_count',
         value=int(parsed), unit='count', raw_value=value, raw_path=raw_path,
         mapping_id='pv_mouse_button_count', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_KEY_ROLE, original_unit='count')


def _emit_weight(result, dictionary, lines, subcategory):
    label, value, raw_line = _find_label(lines, ('Trọng lượng', 'Khối lượng'))
    if label is None:
        return
    raw_path = '/description/%s' % label
    # '44.3g', '56g', '0.12kg'. Marketing tails ('Siêu nhẹ 59g') are not a
    # bare weight and stay raw.
    match = re.fullmatch(
        r'(\d+(?:[.,]\d+)?)\s*(kg|g|gram|gam)\b', value, re.I)
    if match is None:
        result.add_unresolved(raw_path=raw_path, raw_value=value,
                              reason='value:not_a_bare_weight')
        return
    normalized = normalize(match.group(1).replace(',', '.'), match.group(2),
                           'kg')
    if normalized is None:
        result.add_unresolved(raw_path=raw_path, raw_value=value,
                              reason='unit:unknown')
        return
    value_out, unit, original_unit = normalized
    emit(result, dictionary, attribute_id='physical.weight', value=value_out,
         unit=unit, raw_value=value, raw_path=raw_path,
         mapping_id='pv_weight', subcategory=subcategory,
         method=provenance.METHOD_ALIAS,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit=original_unit)


def _emit_dimensions(result, dictionary, lines, subcategory):
    label, value, raw_line = _find_label(lines, ('Kích thước', 'Kích thước'))
    if label is None:
        return
    raw_path = '/description/%s' % label
    # '121mm x 61.3mm x 38mm' / '122.9 x 64.1 x 38.8mm'. 'Full size' is not
    # a dimension and stays raw.
    match = re.fullmatch(
        r'(\d+(?:[.,]\d+)?)\s*(?:mm|cm)?\s*[x×]\s*'
        r'(\d+(?:[.,]\d+)?)\s*(?:mm|cm)?\s*[x×]\s*'
        r'(\d+(?:[.,]\d+)?)\s*(?:mm|cm)', value, re.I)
    if match is None:
        result.add_unresolved(raw_path=raw_path, raw_value=value,
                              reason='value:not_a_dimension_triple')
        return
    emit_text(result, dictionary, attribute_id='physical.dimensions',
              raw_value=value, raw_path=raw_path,
              mapping_id='pv_dimensions', subcategory=subcategory,
              method=provenance.METHOD_REGEX,
              basis=provenance.BASIS_KEY_ROLE)


def _emit_connectivity(result, dictionary, lines, subcategory):
    label, value, raw_line = _find_label(
        lines, ('Kết nối', 'Kết nối chuột', 'Kiểu kết nối', 'Kết nối không dây'))
    if label is None:
        return
    raw_path = '/description/%s' % label
    # The value may name a mixed set ('Bluetooth, 2.4 GHz Wireless, USB').
    # It is a connectivity statement, kept verbatim as a string attribute.
    # The label is dropped: the canonical value is the statement, not the
    # 'Label: ' prefix of the source line.
    emit_text(result, dictionary, attribute_id='connectivity.wireless',
              raw_value=value, raw_path=raw_path,
              mapping_id='pv_connectivity', subcategory=subcategory,
              method=provenance.METHOD_ALIAS,
              basis=provenance.BASIS_KEY_ROLE)


def normalize_pc_components(record, result, dictionary):
    """Normalize one Phong Vũ PC-component record."""
    subcategory = result.subtype.get('subcategory')

    # Brand / model / price are P0 fields carried on the record itself, not
    # on the specification map. They are passed through so the output has a
    # complete identity block.
    _emit_p0_identity(record, result, dictionary, subcategory)

    lines = _description_lines(record.get('description'))
    if not lines:
        # No readable specification lines: the source states its technical
        # claims elsewhere (or not at all). Record that explicitly.
        result.add_unresolved(raw_path='/description',
                              raw_value=record.get('description'),
                              reason='description:no_label_value_lines')
        return

    _emit_dpi(result, dictionary, lines, subcategory)
    _emit_button_count(result, dictionary, lines, subcategory)
    _emit_weight(result, dictionary, lines, subcategory)
    _emit_dimensions(result, dictionary, lines, subcategory)
    _emit_connectivity(result, dictionary, lines, subcategory)


def _emit_p0_identity(record, result, dictionary, subcategory):
    """Pass through the record-level P0 fields that are already trustworthy.

    The SKU is deliberately NOT mapped to ``product.model``: an SKU is a
    retailer part number, and treating it as the manufacturer model would be
    an inference the source does not make.
    """
    brand = record.get('brand')
    if isinstance(brand, str) and brand.strip():
        emit(result, dictionary, attribute_id='manufacturer.brand',
             value=brand.strip(), unit=None, raw_value=brand,
             raw_path='/brand', mapping_id='pv_brand', subcategory=subcategory,
             method=provenance.METHOD_DIRECT,
             basis=provenance.BASIS_EXPLICIT_FIELD)
    model = record.get('model')
    if isinstance(model, str) and model.strip():
        emit_text(result, dictionary, attribute_id='product.model',
                  raw_value=model, raw_path='/model',
                  mapping_id='pv_model', subcategory=subcategory,
                  method=provenance.METHOD_DIRECT,
                  basis=provenance.BASIS_EXPLICIT_FIELD)
