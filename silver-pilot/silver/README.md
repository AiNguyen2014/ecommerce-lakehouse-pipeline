# Silver MVP — Normalization Framework

Stage: **Silver (MVP scope)**. This directory contains the normalization
framework that turns Bronze records into Silver records with canonical
attribute values, provenance and an explicit quality outcome.

**This MVP does not publish.** It does not write to Iceberg, does not write
to `silver/v2/`, and does not modify Bronze. It produces normalized output
that can be reviewed and, later, published by a separate Spark job.

## Layout

```
silver-pilot/silver/
  normalizers/
    common/                       shared, source-agnostic machinery
      dictionary_adapter.py       read-only view of the frozen v2 dictionary
      value_parser.py             value grammars (RAM, resolution, storage, ...)
      unit_normalizer.py          exact unit conversion
      provenance.py               atomic value + provenance record
      quality_validator.py        essential quality checks, conflicts, duplicates
      taxonomy.py                 evidence-tier subtype resolution
      mapping_support.py          plumbing shared by source mappings
      normalization_engine.py     registry, orchestration, failure isolation
    hoanghamobile/                computer monitors
    thuancomputer/                motherboards
    phucanh/                      networking devices
    cellphones/                   desktop computers
    phongvu/                      pc components (description labels)
    fptshop/                      gaming devices (abstention)
  tests/test_normalizers.py       assert-based test runner
  audit/coverage_report.py        coverage and quality audit
```

## Run

```bash
# tests
python silver-pilot/silver/tests/test_normalizers.py

# coverage + quality audit (writes audit/coverage_report.json)
python silver-pilot/silver/audit/coverage_report.py
```

Both run on a bare Python 3.10+ install. No Spark, no cluster, no Iceberg.

## Design rules

These are the rules the framework enforces. A change that breaks one of them
is a defect, not a feature request.

1. **The dictionary is read-only.** The framework never defines its own
   attribute list. It loads `v2/config/silver_v2.json` through
   `dictionary_adapter.py` and asks that dictionary which attributes exist,
   what type they carry, what unit they use and which subcategories they
   apply to.

2. **Scope is enforced.** An attribute only fires for a subcategory the
   dictionary lists. `mouse.sensor_dpi` never fires on a monitor.

3. **Universal attributes are exempt from the subtype gate.** Brand, model,
   weight and dimensions apply to every subcategory, so they may be
   populated even when the subtype is unresolved. This is the only way an
   attribute is emitted without a subtype.

4. **Raw evidence is never discarded.** Every record keeps its complete raw
   specification map under `specifications.unmapped`. An unresolved or
   rejected value keeps its raw path, its raw value and a stated reason.

5. **A conflict is a disagreement, not a repetition.** Two source keys that
   normalize to the same value are corroboration. Only claims that differ
   after normalization are reported as conflicts.

6. **No silent preference.** When a source states the same fact in several
   keys, every claim is emitted with its own provenance. The quality report
   shows the disagreement; the framework does not pick a winner.

7. **A compound value is not forced into a scalar.** A refresh-rate range
   ('48 to 300Hz') stays raw when the dictionary has no way to represent it.

8. **Abstention is a valid outcome.** A mapping with no validated evidence
   emits no canonical value and records why. FPT Shop gaming devices is the
   reference implementation.

9. **Failure is isolated.** A broken record or a broken mapping never
   aborts a batch. The error is recorded on that record's result.

## Subtype resolution

`taxonomy.py` resolves the canonical subcategory in three tiers:

| Tier | Meaning | Usable for P1 |
|---|---|---|
| `TIER_1_EXPLICIT` | one unambiguous direct signal | yes |
| `TIER_2_CORROBORATED` | two or more independent signals agree | yes |
| `TIER_3_INSUFFICIENT` | not enough evidence, or the evidence conflicts | no |

The source category alone never resolves a subtype. Signals derived from the
same source key are never counted as independent. The existing Silver v2
classifier stays the first authority; the evidence resolver only runs when v2
abstains.

## Attribute coverage per source

| Source | Category | P1 attributes in scope |
|---|---|---|
| Hoàng Hà Mobile | computer_monitors | screen size, resolution (w/h/label), refresh rate, panel |
| Thuận Computer | motherboards | chipset, RAM slot count, RAM supported maximum, RAM technology, model, brand, rear I/O |
| Phúc Anh | networking_devices | LAN speed, port count, PoE capability, Wi-Fi bands, connectivity |
| CellphoneS | desktop_computers | CPU model/vendor, GPU model/vendor, RAM capacity/technology, storage capacity/type/protocol, PSU rating, brand, model, display |
| Phong Vũ | pc_components | mouse DPI, weight, dimensions, connectivity, brand |
| FPT Shop | gaming_devices | none — abstention |

Attributes the current dictionary does not define (motherboard socket, case,
cooler, chipset strings on assembled PCs, mouse button count, battery
capacity) stay raw by design. Adding them means extending the v2 dictionary
first, then the mapping.
