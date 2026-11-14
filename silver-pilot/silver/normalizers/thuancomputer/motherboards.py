"""Thuận Computer - motherboards (MVP).

P1 attributes in scope for this category: chipset, socket, form factor, the
motherboard RAM claims, the model and the brand, plus the rear I/O
connectivity string.

Still deferred
--------------
- ``Khe cắm ổ cứng`` (M.2 / SATA counts) and ``Khe cắm mở rộng`` (PCIe
  slots): no canonical attribute exists.

Only compound values whose parts are unambiguous are split. When a RAM claim
cannot be separated reliably the raw value is kept and recorded as
unresolved.
"""
from __future__ import annotations

from ..common import provenance
from ..common.mapping_support import emit, emit_text, is_blank, raw_value_at
from ..common.value_parser import module_bundle

CHIPSET_KEYS = ('Chipset', 'Chiipset')
MODEL_KEYS = ('Model', 'Mã sản phẩm', 'Tên sản phẩm')
BRAND_KEYS = ('Thương hiệu', 'Hãng sản xuất')
RAM_SLOT_KEYS = ('Khe cắm RAM', 'Số khe RAM', 'Hỗ trợ RAM', 'Số khe bộ nhớ')
RAM_TYPE_KEYS = ('Loại RAM', 'Loại Ram', 'Chuẩn RAM', 'Loại bộ nhớ')
SOCKET_KEYS = ('Socket', 'Hỗ trợ socket')
FORM_FACTOR_KEYS = ('Kích thước',)
CONNECTIVITY_KEYS = ('Cổng xuất hình', 'USB', 'Cổng kết nối')


def _first_value(specifications, keys):
    for key in keys:
        value = raw_value_at(specifications, key)
        if not is_blank(value):
            return key, value
    return None, None


def _emit_chipset(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, CHIPSET_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    text = raw.strip() if isinstance(raw, str) else None
    if not text:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_chipset_name')
        return
    emit(result, dictionary, attribute_id='motherboard.chipset', value=text,
         unit=None, raw_value=raw, raw_path=raw_path,
         mapping_id='tc_motherboard_chipset', subcategory=subcategory,
         method=provenance.METHOD_ALIAS,
         basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_socket_and_form_factor(result, dictionary, specifications,
                                 subcategory):
    for keys, attribute_id, mapping_id in (
        (SOCKET_KEYS, 'motherboard.socket', 'tc_motherboard_socket'),
        (FORM_FACTOR_KEYS, 'motherboard.form_factor',
         'tc_motherboard_form_factor'),
    ):
        key, raw = _first_value(specifications, keys)
        if key is None:
            continue
        emit_text(result, dictionary, attribute_id=attribute_id,
                  raw_value=raw, raw_path='/specifications/%s' % key,
                  mapping_id=mapping_id, subcategory=subcategory,
                  method=provenance.METHOD_ALIAS,
                  basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_ram(result, dictionary, specifications, subcategory):
    """Split the RAM claims into slot count, supported maximum and type.

    The three claims live in different source keys and are emitted
    separately, so a record that states only 'Loại RAM' still gets its
    technology value.
    """
    key, raw = _first_value(specifications, RAM_SLOT_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        parsed = module_bundle(raw)
        if parsed is None:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:ram_claim_not_separable')
        else:
            if parsed.slot_count is not None:
                emit(result, dictionary, attribute_id='memory.slot_count',
                     value=parsed.slot_count, unit='count', raw_value=raw,
                     raw_path=raw_path, mapping_id='tc_motherboard_ram_slots',
                     subcategory=subcategory, method=provenance.METHOD_REGEX,
                     basis=provenance.BASIS_DECLARED_UNIT, original_unit='count')
            if parsed.supported_max_gb is not None:
                emit(result, dictionary, attribute_id='memory.supported_maximum',
                     value=parsed.supported_max_gb, unit='GB', raw_value=raw,
                     raw_path=raw_path, mapping_id='tc_motherboard_ram_max',
                     subcategory=subcategory, method=provenance.METHOD_REGEX,
                     basis=provenance.BASIS_DECLARED_UNIT, original_unit='GB')
            if parsed.technology:
                emit(result, dictionary, attribute_id='memory.technology',
                     value=parsed.technology, unit=None, raw_value=raw,
                     raw_path=raw_path, mapping_id='tc_motherboard_ram_technology',
                     subcategory=subcategory, method=provenance.METHOD_REGEX,
                     basis=provenance.BASIS_DECLARED_UNIT)
            if parsed.frequency_mhz is not None:
                emit(result, dictionary, attribute_id='memory.frequency_mhz',
                     value=parsed.frequency_mhz, unit='MHz', raw_value=raw,
                     raw_path=raw_path, mapping_id='tc_motherboard_ram_frequency',
                     subcategory=subcategory, method=provenance.METHOD_REGEX,
                     basis=provenance.BASIS_DECLARED_UNIT, original_unit='MHz')

    key, raw = _first_value(specifications, RAM_TYPE_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        parsed = module_bundle(raw)
        technology = parsed.technology if parsed else None
        if technology is None and isinstance(raw, str):
            text = raw.strip()
            if text and len(text) <= 12 and ' ' not in text:
                technology = text
        if technology:
            emit(result, dictionary, attribute_id='memory.technology',
                 value=technology, unit=None, raw_value=raw, raw_path=raw_path,
                 mapping_id='tc_motherboard_ram_type', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_EXPLICIT_FIELD)
        else:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:ram_type_not_recognized')


def _emit_model_and_brand(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, MODEL_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        emit_text(result, dictionary, attribute_id='product.model',
                  raw_value=raw, raw_path=raw_path,
                  mapping_id='tc_motherboard_model', subcategory=subcategory,
                  method=provenance.METHOD_ALIAS,
                  basis=provenance.BASIS_EXPLICIT_FIELD)
    key, raw = _first_value(specifications, BRAND_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        if isinstance(raw, str):
            emit(result, dictionary, attribute_id='manufacturer.brand',
                 value=raw.strip(), unit=None, raw_value=raw, raw_path=raw_path,
                 mapping_id='tc_motherboard_brand', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_connectivity(result, dictionary, specifications, subcategory):
    """The rear I/O description is kept verbatim as one composite claim."""
    for key in CONNECTIVITY_KEYS:
        raw = raw_value_at(specifications, key)
        if is_blank(raw):
            continue
        raw_path = '/specifications/%s' % key
        emit_text(result, dictionary, attribute_id='connectivity.interfaces',
                  raw_value=raw, raw_path=raw_path,
                  mapping_id='tc_motherboard_connectivity',
                  subcategory=subcategory, method=provenance.METHOD_ALIAS,
                  basis=provenance.BASIS_EXPLICIT_FIELD, max_length=300)


def normalize_motherboards(record, result, dictionary):
    """Normalize one Thuận Computer motherboard record."""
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

    if subcategory != 'motherboards':
        result.add_unresolved(raw_path='/specifications', raw_value=specifications,
                              reason='subtype:not_motherboards')
        return

    _emit_chipset(result, dictionary, specifications, subcategory)
    _emit_socket_and_form_factor(result, dictionary, specifications,
                                 subcategory)
    _emit_ram(result, dictionary, specifications, subcategory)
    _emit_model_and_brand(result, dictionary, specifications, subcategory)
    _emit_connectivity(result, dictionary, specifications, subcategory)
