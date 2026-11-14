"""CellphoneS - desktop computers (MVP).

P1 attributes in scope: CPU model and vendor, GPU model, installed RAM
capacity and technology, storage capacity and type, power-supply rating,
display size and resolution when the record states them, brand and model.

Conflicting source fields
-------------------------
This source states the same hardware in several keys, and the statements are
not always equal:

``cpu`` / ``laptop_cpu`` / ``pc_lap_rap_cpu``
    ``laptop_cpu`` is a coarse filter label ('Intel Core i3'); ``cpu`` and
    ``pc_lap_rap_cpu`` are the specific part. All three are kept as separate
    claims with their own provenance. The quality report marks them as a
    conflict when they disagree; no value is silently preferred.

``hdd_sdd`` / ``o_cung_laptop`` / ``pc_lap_rap_ssd``
    ``hdd_sdd`` is a bare capacity, ``o_cung_laptop`` and ``pc_lap_rap_ssd``
    are marketing strings naming a device and a protocol. They describe
    different levels of detail, so each keeps its own claim.

Deferral
--------
The dictionary has no canonical attribute for the chipset string
(``pc_lap_rap_chip_set``), the motherboard, the case, the cooler or the
rear I/O panel of the assembled PC, so those stay raw.
"""
from __future__ import annotations

import re

from ..common import provenance
from ..common import unit_normalizer
from ..common.mapping_support import emit, emit_text, is_blank, raw_value_at
from ..common.value_parser import (cpu_vendor, gpu_vendor, installed_kit,
                                   module_bundle, psu_rating, resolution,
                                   storage_claim, verbatim_text)

CPU_MODEL_KEYS = ('pc_lap_rap_cpu', 'cpu', 'laptop_cpu')
GPU_MODEL_KEYS = ('pc_lap_rap_vga', 'vga')
CHIPSET_KEYS = ('pc_lap_rap_chip_set',)
RAM_CAPACITY_KEYS = ('laptop_ram', 'pc_lap_rap_ram')
RAM_TECH_KEYS = ('laptop_loai_ram',)
RAM_SLOT_KEYS = ('laptop_so_khe_ram',)
STORAGE_KEYS = ('pc_lap_rap_ssd', 'o_cung_laptop', 'hdd_sdd')
PSU_KEYS = ('pc_lap_rap_nguon',)
BRAND_KEYS = ('manufacturer', 'maytinhdeban_hang_san_xuat')
# 'additional_information' holds the seller's internal code ('PC.CPS.150'),
# not a manufacturer model, so it is not mapped to product.model.
MODEL_KEYS = ()
DISPLAY_SIZE_KEYS = ('display_size',)
DISPLAY_RESOLUTION_KEYS = ('display_resolution',)


def _first_value(specifications, keys):
    for key in keys:
        value = raw_value_at(specifications, key)
        if not is_blank(value):
            return key, value
    return None, None


def _emit_cpu(result, dictionary, specifications, subcategory):
    """Emit every CPU claim separately; never merge or prefer one."""
    for key in CPU_MODEL_KEYS:
        raw = raw_value_at(specifications, key)
        if is_blank(raw):
            continue
        raw_path = '/specifications/%s' % key
        text = verbatim_text(raw, max_len=120)
        if text is None:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:not_verbatim_text')
            continue
        # 'CPU Intel Core i3 13100F' carries a catalog prefix.
        cleaned = text
        for prefix in ('CPU ', 'VGA '):
            if cleaned.upper().startswith(prefix.upper()):
                cleaned = cleaned[len(prefix):].strip()
        emit(result, dictionary, attribute_id='cpu.model', value=cleaned,
             unit=None, raw_value=raw, raw_path=raw_path,
             mapping_id='cp_cpu_model', subcategory=subcategory,
             method=provenance.METHOD_ALIAS,
             basis=provenance.BASIS_EXPLICIT_FIELD)
        vendor = cpu_vendor(cleaned)
        if vendor is not None:
            emit(result, dictionary, attribute_id='cpu.manufacturer',
                 value=vendor.vendor, unit=None, raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_cpu_manufacturer',
                 subcategory=subcategory, method=provenance.METHOD_RULE,
                 basis=provenance.BASIS_KEY_ROLE)


def _emit_gpu(result, dictionary, specifications, subcategory):
    for key in GPU_MODEL_KEYS:
        raw = raw_value_at(specifications, key)
        if is_blank(raw):
            continue
        raw_path = '/specifications/%s' % key
        text = verbatim_text(raw, max_len=120)
        if text is None:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:not_verbatim_text')
            continue
        cleaned = text
        if cleaned.upper().startswith('VGA '):
            cleaned = cleaned[4:].strip()
        if cleaned.casefold() == 'onboard':
            # 'Onboard' states that there is no discrete GPU; it is not a
            # GPU model.
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:onboard_is_not_a_gpu_model')
            continue
        emit(result, dictionary, attribute_id='gpu.model', value=cleaned,
             unit=None, raw_value=raw, raw_path=raw_path,
             mapping_id='cp_gpu_model', subcategory=subcategory,
             method=provenance.METHOD_ALIAS,
             basis=provenance.BASIS_EXPLICIT_FIELD)
        vendor = gpu_vendor(cleaned)
        if vendor is not None:
            emit(result, dictionary, attribute_id='gpu.manufacturer',
                 value=vendor.vendor, unit=None, raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_gpu_manufacturer',
                 subcategory=subcategory, method=provenance.METHOD_RULE,
                 basis=provenance.BASIS_KEY_ROLE)


def _emit_chipset(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, CHIPSET_KEYS)
    if key is None:
        return
    emit_text(result, dictionary, attribute_id='motherboard.chipset',
                   raw_value=raw, raw_path='/specifications/%s' % key,
                   mapping_id='cp_motherboard_chipset', subcategory=subcategory,
                   method=provenance.METHOD_ALIAS,
                   basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_ram(result, dictionary, specifications, subcategory):
    """Installed RAM capacity.

    ``laptop_ram`` is a bare capacity ('8GB'); ``pc_lap_rap_ram`` is a product
    string ('RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)'). Both are claims about
    the installed memory and are kept separately.
    """
    for key in RAM_CAPACITY_KEYS:
        raw = raw_value_at(specifications, key)
        if is_blank(raw):
            continue
        raw_path = '/specifications/%s' % key
        # Bare capacity ('8GB') is parsed first; a RAM product string is then
        # decomposed only when its capacity and module breakdown agree.
        parsed = module_bundle(raw) or installed_kit(raw)
        capacity = parsed.installed_capacity_gb if parsed else None
        if capacity is None:
            # 'RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)' is a product string, not
            # a bare capacity; it is decomposed only when it is unambiguous.
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:ram_claim_not_separable')
            continue
        emit(result, dictionary, attribute_id='memory.installed_capacity_gb',
             value=capacity, unit='GB', raw_value=raw, raw_path=raw_path,
             mapping_id='cp_ram_installed', subcategory=subcategory,
             method=provenance.METHOD_REGEX,
             basis=provenance.BASIS_DECLARED_UNIT, original_unit='GB')
        if parsed.technology:
            emit(result, dictionary, attribute_id='memory.technology',
                 value=parsed.technology, unit=None, raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_ram_technology',
                 subcategory=subcategory, method=provenance.METHOD_REGEX,
                 basis=provenance.BASIS_DECLARED_UNIT)

    key, raw = _first_value(specifications, RAM_TECH_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        parsed = module_bundle(raw)
        technology = parsed.technology if parsed else None
        if technology is None and isinstance(raw, str):
            text = raw.strip()
            if text.upper().startswith(('DDR', 'LPDDR')):
                technology = text.split()[0]
        if technology:
            emit(result, dictionary, attribute_id='memory.technology',
                 value=technology, unit=None, raw_value=raw, raw_path=raw_path,
                 mapping_id='cp_ram_technology', subcategory=subcategory,
                 method=provenance.METHOD_ALIAS,
                 basis=provenance.BASIS_EXPLICIT_FIELD)
        else:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:ram_type_not_recognized')

    key, raw = _first_value(specifications, RAM_SLOT_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        parsed = module_bundle(raw)
        if parsed is not None and parsed.slot_count is not None:
            emit(result, dictionary, attribute_id='memory.slot_count',
                 value=parsed.slot_count, unit='count', raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_ram_slots',
                 subcategory=subcategory, method=provenance.METHOD_REGEX,
                 basis=provenance.BASIS_DECLARED_UNIT, original_unit='count')
        else:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:ram_slot_claim_not_separable')


def _emit_storage(result, dictionary, specifications, subcategory):
    """Storage claims.

    ``hdd_sdd`` is a bare capacity, the other two name a device. Each claim
    is emitted on its own path so that a disagreement is visible as a
    conflict rather than being resolved silently.
    """
    for key in STORAGE_KEYS:
        raw = raw_value_at(specifications, key)
        if is_blank(raw):
            continue
        raw_path = '/specifications/%s' % key
        claim = storage_claim(raw)
        if claim is None:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:storage_claim_not_separable')
            continue
        if claim.capacity_gb is not None:
            emit(result, dictionary, attribute_id='storage.capacity_gb',
                 value=claim.capacity_gb, unit='GB', raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_storage_capacity',
                 subcategory=subcategory, method=provenance.METHOD_REGEX,
                 basis=provenance.BASIS_DECLARED_UNIT, original_unit='GB')
        if claim.device_type:
            emit(result, dictionary, attribute_id='storage.device_type',
                 value=claim.device_type, unit=None, raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_storage_device_type',
                 subcategory=subcategory, method=provenance.METHOD_RULE,
                 basis=provenance.BASIS_KEY_ROLE)
        if claim.protocol:
            emit(result, dictionary, attribute_id='storage.protocol',
                 value=claim.protocol, unit=None, raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_storage_protocol',
                 subcategory=subcategory, method=provenance.METHOD_RULE,
                 basis=provenance.BASIS_KEY_ROLE)


def _emit_psu(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, PSU_KEYS)
    if key is None:
        return
    raw_path = '/specifications/%s' % key
    claim = psu_rating(raw)
    if claim is None or claim.watts is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw,
                              reason='value:not_a_psu_rating')
        return
    emit(result, dictionary, attribute_id='power.psu_rating',
         value=claim.watts, unit='W', raw_value=raw, raw_path=raw_path,
         mapping_id='cp_psu_rating', subcategory=subcategory,
         method=provenance.METHOD_REGEX,
         basis=provenance.BASIS_DECLARED_UNIT, original_unit='W')
    if claim.efficiency_claim:
        emit(result, dictionary, attribute_id='power.efficiency_claim',
             value=claim.efficiency_claim, unit=None, raw_value=raw,
             raw_path=raw_path, mapping_id='cp_psu_efficiency',
             subcategory=subcategory, method=provenance.METHOD_REGEX,
             basis=provenance.BASIS_DECLARED_UNIT)


def _emit_brand_and_model(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, BRAND_KEYS)
    if key is not None and isinstance(raw, str):
        raw_path = '/specifications/%s' % key
        emit(result, dictionary, attribute_id='manufacturer.brand',
             value=raw.strip(), unit=None, raw_value=raw, raw_path=raw_path,
             mapping_id='cp_brand', subcategory=subcategory,
             method=provenance.METHOD_ALIAS,
             basis=provenance.BASIS_EXPLICIT_FIELD)
    key, raw = _first_value(specifications, MODEL_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        emit_text(result, dictionary, attribute_id='product.model',
                  raw_value=raw, raw_path=raw_path,
                  mapping_id='cp_model', subcategory=subcategory,
                  method=provenance.METHOD_ALIAS,
                  basis=provenance.BASIS_EXPLICIT_FIELD)


def _emit_display(result, dictionary, specifications, subcategory):
    key, raw = _first_value(specifications, DISPLAY_SIZE_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        match = re.search(r'(\d+(?:[.,]\d+)?)\s*inch', str(raw), re.I)
        if match:
            normalized = unit_normalizer.normalize(
                match.group(1).replace(',', '.'), 'inch', 'inch')
            if normalized is not None:
                emit(result, dictionary, attribute_id='display.size_inches',
                     value=normalized[0], unit='inch', raw_value=raw,
                     raw_path=raw_path, mapping_id='cp_display_size',
                     subcategory=subcategory, method=provenance.METHOD_REGEX,
                     basis=provenance.BASIS_DECLARED_UNIT,
                     original_unit='inch')
        else:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:not_a_screen_size')

    key, raw = _first_value(specifications, DISPLAY_RESOLUTION_KEYS)
    if key is not None:
        raw_path = '/specifications/%s' % key
        parsed = resolution(raw)
        if parsed is None:
            result.add_unresolved(raw_path=raw_path, raw_value=raw,
                                  reason='value:not_a_resolution_pair')
        else:
            emit(result, dictionary, attribute_id='display.resolution_width_px',
                 value=parsed.width_px, unit='pixel', raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_display_resolution',
                 subcategory=subcategory, method=provenance.METHOD_REGEX,
                 basis=provenance.BASIS_DECLARED_UNIT, original_unit='pixel')
            emit(result, dictionary, attribute_id='display.resolution_height_px',
                 value=parsed.height_px, unit='pixel', raw_value=raw,
                 raw_path=raw_path, mapping_id='cp_display_resolution',
                 subcategory=subcategory, method=provenance.METHOD_REGEX,
                 basis=provenance.BASIS_DECLARED_UNIT, original_unit='pixel')


def normalize_desktop_computers(record, result, dictionary):
    """Normalize one CellphoneS desktop computer record."""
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

    # Brand is a universal identity claim and does not require a computer
    # subtype. Computer-specific attributes remain gated below.
    _emit_brand_and_model(result, dictionary, specifications, subcategory)
    if subcategory not in ('desktop_pcs', 'all_in_one_pcs', 'mini_pcs'):
        result.add_unresolved(raw_path='/specifications', raw_value=specifications,
                              reason='subtype:not_a_computer')
        return

    _emit_cpu(result, dictionary, specifications, subcategory)
    _emit_gpu(result, dictionary, specifications, subcategory)
    _emit_chipset(result, dictionary, specifications, subcategory)
    _emit_ram(result, dictionary, specifications, subcategory)
    _emit_storage(result, dictionary, specifications, subcategory)
    _emit_psu(result, dictionary, specifications, subcategory)
    _emit_display(result, dictionary, specifications, subcategory)
