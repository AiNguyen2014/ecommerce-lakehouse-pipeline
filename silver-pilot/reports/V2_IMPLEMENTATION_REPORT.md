# Atomic Silver v2 — ASUS lab implementation

Branch: `silver-test`. Execution date: 2026-10-29, Asia/Bangkok.

The modular v2 implementation has executed against the complete eligible snapshot on the existing ASUS Spark 3.5.7 / Iceberg 1.10.0 cluster. It published into an isolated test namespace and passed a real-data idempotent rerun. Current products remain empty because no supplier identity policy has independent verification. This is a lab implementation with explicit evidence gaps, not a production readiness approval.

## Code and configuration

New files:

- `silver-pilot/silver/jobs/silver_v2.py`: separate host/Spark CLI, preview and publication switches.
- `silver-pilot/silver/v2/__init__.py`, `core.py`: exact JSON/Decimal handling, taxonomy, guarded atomic parsing, compatibility reads, product validation and identity policies.
- `silver-pilot/silver/v2/inputs.py`: verified descriptors/manifests/markers, hashes, bounded streaming, stable observation/file identities.
- `silver-pilot/silver/v2/spark_schema.py`: explicit product, atomic-value, observation and publication schemas.
- `silver-pilot/silver/v2/history.py`: distributed duplicate, URL conflict, verified chronology and current selection gates.
- `silver-pilot/silver/v2/publication.py`: owned test table, exclusive writer lock, single commit boundary, snapshot pinning and reconciliation.
- `silver-pilot/silver/v2/spark_pipeline.py`: worker execution, immutable file ledger, prepublication checks and Iceberg round-trip checks.
- `silver-pilot/silver/v2/audit.py`: bounded host audit, independent ground-truth joins and previews.
- `silver-pilot/silver/v2/build_config.py`, `config/silver_v2.json`, `config/atomic_dictionary_v2.json`: versioned configuration and reproducible build from frozen evidence.
- `silver-pilot/silver/v2/package_snapshot.py`: hash-manifested verified copies and worker ZIP for the ASUS lab.
- `silver-pilot/silver/v2/tests/test_core.py`, `test_inputs.py`, `test_atomic_bindings.py`, `test_compatibility.py`, `spark_contracts.py`, `diagnose_publication.py`.
- `silver-pilot/run_v2_asus.ps1`: existing-container resource preflight and sequential lab execution. `run_v2_local.ps1` supports the separate portable environment; it was not used for these ASUS data runs.
- `silver-pilot/validation/v2_postflight.py`: separate read-only publication validator.
- `silver-pilot/reports/.gitignore`, this report and `acceptance_results.json`. Large previews, bundles and runtime evidence are ignored by Git.

The previous G0 validation files are existing user work and remain unchanged. No commit or push was performed.

`silver_pilot.py` is unchanged, SHA256 `07e91853ddf2431ea4667487dc5857ab6cde6eb746d5be4d9897521c8cf9ba7d`. Bronze, C/D/E/F evidence, reviewed labels, Docker Compose and infrastructure were not modified. The five configuration provenance hashes and all 178 original local Bronze descriptors/manifests/markers were rechecked successfully. No Ozone or Ubuntu publication occurred.

## Actual input and coverage

The frozen profiling snapshot contains 304 files and 136,365 observations. The complete verified scan processed **178 files / 93,404 observations / 61 units / 6 suppliers**. The remaining 126 files were excluded: 108 partial/unvalidated, 17 finalized/unvalidated and one incident-affected file. No diagnostic-only record entered transformation or the accuracy denominator.

| Supplier | Configured units | Verified units | Observations | Valid history | Observations with attributes |
|---|---:|---:|---:|---:|---:|
| cellphones | 12 | 10 | 9,583 | 9,583 | 34 |
| fptshop | 13 | 7 | 444 | 444 | 0 |
| hoanghamobile | 8 | 8 | 4,676 | 4,606 | 242 |
| phongvu | 11 | 11 | 66,987 | 66,987 | 0 |
| phucanh | 14 | 11 | 6,688 | 6,688 | 1,094 |
| thuancomputer | 14 | 14 | 5,026 | 5,026 | 531 |
| Total | 72 | 61 | 93,404 | 93,334 | 1,901 |

Eleven units have no verified input in this snapshot:

- CellphoneS: `audio_devices`, `televisions`.
- FPT: `accessories`, `cameras`, `computer_components`, `computer_monitors`, `laptops`, `mobile_devices`.
- Phuc Anh: `computer_components`, `desktop_computers`, `gaming_computers`.

All 72 registry entries must remain visible in reconciliation, including zero-input units. A complete scan of eligible files does not mean 72 successful source units.

## Dictionary, schema and measured normalization

The dictionary declares 73 IDs: all 54 legacy IDs plus 19 atomic additions. The taxonomy retains the approved 9 main categories and exactly 43 subcategories, including separate SSD/HDD categories. Every product projection retains exactly the original 22 top-level fields.

`specifications` is nullable; when present it contains `attributes` and `unmapped`. Each attribute value has `text_value`, `number_value` (Decimal(30,6)), `boolean_value`, unit, qualifier, raw value/path, original unit token, relationship ID, mapping ID, observation ID, source/category/schema and input SHA256. The complete original specifications tree remains under `unmapped['/specifications']`, including mapped originals, containers and NULL children. A missing printed unit remains NULL rather than being invented from a canonical unit. Product prices use Decimal(20,4), discount Decimal(9,4), rating Decimal(12,4); unsupported precision is quarantined without rounding.

Only the existing **67 conditional mappings** are enabled through exact source, category, schema, profiled file, subtype, path and value guards. The 19 manufacturer conditions require a nonempty product brand and trim/casefold equality; dictionary membership does not approve another alias. Adapter versions were not captured in the evidence, so the implementation pins exact profiled file descriptors rather than inventing adapter versions.

Observed outputs: **5,322 atomic values across 11 IDs**, on **1,901 / 93,334 valid observations (2.04%)**. These are observation counts, not deduplicated product or listing counts. There were 5,228 mapped source paths out of 824,507 raw scalar paths (the latter includes metadata; this ratio is not technical semantic coverage).

| Emitted attribute ID | Values |
|---|---:|
| display.refresh_rate_hz | 1,073 |
| display.size_inches | 694 |
| memory.technology | 683 |
| display.panel | 672 |
| cpu.cores | 552 |
| cpu.threads | 508 |
| software.operating_system | 461 |
| manufacturer.brand | 416 |
| display.resolution_width_px | 94 |
| display.resolution_height_px | 94 |
| cpu.base_power | 75 |

CPU/GPU manufacturer/model, role-specific clocks, memory kit arithmetic, one-device storage, literal GPU classification, memory MHz versus MT/s, and verified gamut coverage parsers are implemented and contract-tested. Their new source bindings remain disabled unless explicit scoped review evidence exists. Their presence is not a claim of observed source coverage. Legacy aliases can read atomic values without duplicated storage; resolution compatibility only combines width/height from the same explicit claim and relationship.

FPT product-section extraction is insufficient, so it emits no hardware claims and abstains on taxonomy. Phong Vu metadata, including `parent_product_id`, does not become hardware attributes. CellphoneS technical and metadata paths remain distinct. Hoang Ha composite/variant claims remain raw when a full-match guard cannot represent them. Phuc Anh partial/incident files remain excluded. Thuan Computer module/kit, installed/supported and CPU/PSU/cooler roles are not interchanged.

## Classification evaluation

Predictions are computed from raw products before joining the independently confirmed F labels. Neither proposed labels nor ground truth are input to the classifier. Source categories do not force a mixed collection into one subtype. Whole-PC and compatibility/accessory guards prevent the known bundled-monitor false positive; ambiguous roles produce UNKNOWN.

On **327 confirmed verified taxonomy fixtures** there are **120 correct, 0 incorrect and 207 abstentions**, with no missing actual classifier result:

- End-to-end accuracy: **120/327 = 36.70%**, counting abstention as unsuccessful classification.
- Selective accuracy: **120/120 = 100%**, only among specific predictions.
- Abstention rate: **207/327 = 63.30%**.
- Diagnostic records in denominator: **0**.

| Supplier | Correct | Incorrect | Abstained | Confirmed fixtures |
|---|---:|---:|---:|---:|
| cellphones | 8 | 0 | 50 | 58 |
| fptshop | 0 | 0 | 17 | 17 |
| hoanghamobile | 33 | 0 | 22 | 55 |
| phongvu | 0 | 0 | 58 | 58 |
| phucanh | 33 | 0 | 18 | 51 |
| thuancomputer | 46 | 0 | 42 | 88 |

This is an evaluation of the reviewed fixture set, not an estimate of accuracy on all 93,404 observations or every one of the 43 subcategories. Among valid full-snapshot observations, 86,008 remain UNKNOWN. Attribute semantic accuracy, precision against expected values/units and generalization to unreviewed aliases remain **NOT_MEASURABLE**: independently confirmed attribute expected-value/unit pairs = **0**. No arbitrary acceptance accuracy target was introduced.

## History, quarantine and preservation

All **93,334 valid observations** remain in history, including duplicates, unchanged observations and identity-review/conflict records. The real dataset has 82,253 `IDENTITY_REVIEW` events, 11,081 `IDENTITY_CONFLICT` events and 70 invalid `QUARANTINED` observations. Verified chronology and independent current listing survival were exercised with synthetic contracts; real unverified identities are not presented as verified temporal product histories.

The quarantine dataset contains **11,151 observations**:

- **70** normalization failures, all `rating:scale_no_rounding`; originals are retained without rounding ratings to fit.
- **11,081** valid identity-conflict observations, caused by shared source/marketplace URL anchors with multiple native identities/listings. These also remain in history; quarantine and history are intentionally overlapping datasets.

Current products = **0**. The inherited verified supplier identity policy set is empty; a stable-looking SKU, URL or item ID is not promoted to independently verified identity.

Prepublication and Iceberg round-trip checks preserved raw specifications on **93,334/93,334 valid observations**, including **4,371/4,371 NULL specifications**. All emitted attribute raw values resolve back to their original raw paths. Invalid observations retain original JSON or original line bytes as quarantine evidence. The 20,163 observations with NULL/zero price keep those values; hardware specifications and prices are not guessed.

## Iceberg publication and runtime evidence

Physical table: `silver_v2_local.silver_v2_test_20261028.publication_v2`.

Warehouse: `file:///lakehouse/silver_v2_20261028_a/output/warehouse` on the existing persistent `asus-spark-iceberg_lakehouse` volume. Source/code copies live under `/lakehouse/silver_v2_20261028_a/repo`; only new test staging/output paths were written. Both existing containers retain their caps: master **1 CPU / 3 GiB**, worker **2 CPU / 3 GiB**; driver **1g**, executor **1536m / 2 cores**, total executor cores **2**. Jobs were sequential and preflight required Windows/WSL free RAM, free volume space, exact runtime JAR, no active application and two free worker cores.

The seven logical datasets derive from **one pinned physical snapshot**, using `publication.pinned_store()` and `publication.dataset_frames()`. This avoids implying that seven independent Iceberg commits form a transaction. Snapshot-based atomic publication follows the [Iceberg reliability model](https://iceberg.apache.org/docs/1.10.0/reliability/); incremental updates use guarded [Iceberg Spark writes](https://iceberg.apache.org/docs/1.10.0/spark-writes/). The Hadoop catalog has no durable view catalog, so these are reader projections rather than seven separately committed tables.

| Logical dataset | Rows |
|---|---:|
| current_products | 0 |
| observation_history | 93,334 |
| normalized_product_attributes | 5,322 |
| unmapped_specifications | 88,963 |
| quarantine | 11,151 |
| quality_reports | 178 |
| processing_ledger | 178 |

Physical envelope keys are `(record_type, record_key)`; independently checked physical rows = 93,404 observations + 178 quality records + 178 ledger records = **93,760**. Raw product evidence is carried once per observation; logical datasets are projections. A single publication snapshot atomically contains observations and completed-file ledger entries. Reader snapshots are pinned; ownership/config/code fingerprints, source rehashing, duplicate-plan rejection, single-writer lock and post-commit reconciliation gate writes. An uncertain commit retains its lock for explicit investigation.

The full publish returned `COMMITTED_AND_RECONCILED_SINGLE_TABLE`, snapshot **6064449025761976515**. The real-data rerun returned `IDEMPOTENT_RECONCILED_NO_WRITE`, processed **0** pending files, skipped **178**, retained the same snapshot and reconciled equal counts/datasets. Earlier synthetic contract artifacts, including an injected-failure lock and the initial failed fixture-key experiment, were retained for traceability; they are separate warehouses, not the real-data table.

A resumption check found yesterday's full attempt had no completed report. Today an inspected read-only attempt exposed premature Python-only `SparkConf` fallback to local mode; that attempt was stopped before publication. The fix inherits spark-submit settings, explicitly requests the ASUS master in its launcher, validates the actual master and has a cluster-master contract. The successful representative/full/publish/repeat runs all used `spark://spark-master:7077`. Resource caps were not increased.

Independent postflight **PASS**: 93,760/93,760 physical envelope hashes recomputed, no duplicate record keys, 178/178 input descriptors rehashed unchanged, 178 file ledgers reconciled with actual counts, and all 72 registry entries reconciled. It observed exactly one main-table snapshot, matching publish and repeat. Exact within-batch raw duplicates observed = 0; the synthetic contract verifies duplicate retention when present. This does not imply there are no semantically repeated observations across batches or suppliers.

Identity conflicts by supplier: CellphoneS 514, Hoang Ha 4,157, Phong Vu 6,392, Phuc Anh 18, FPT 0, Thuan Computer 0. These are observations requiring review, not confirmed counts of bad unique products.

Fetched evidence: [ASUS execution, previews and postflight](v2_20261029_asus_evidence/evidence_20261029_e/). Its source ZIP SHA256 is `d587a316fef729e3f6beb0c4072a9342eb745d5e8cc7dfcf4786e2ad23deb395` (2,379,636 bytes), checked after transfer. Important files:

- `full/execution_report.json`, `publish/execution_report.json`, `repeat/execution_report.json`: actual counts, resource settings, taxonomy metrics, input custody and snapshot identity.
- `postflight/publication_validation.json`, `unit_reconciliation.csv`, `attribute_coverage.csv`, `issue_causes.csv`: independent read-back, all-unit status and source-specific coverage.
- `full/taxonomy_predictions.csv`, `full/confusion_matrix.csv`: 327 actual prediction/ground-truth outcomes.
- `final_runs/`: completed resource preflights and Spark logs, including five passing distributed contracts. `postflight.log` contains the independent validator result; `resources_after.json` confirms unchanged container caps. `effective_manifest.json` records 558/558 effective staging-file hashes checked.
- `representative/products_preview`, `history_preview`, `quarantine_preview`, `attributes_preview`: Spark JSONL part files with NULLs retained. Product previews include unverified normalized observations; history carries their explicit identity status. These are inspection files, not published current products.
- [Complete host product preview](v2_20261028_host_full_final/products_preview.jsonl) and [host quality report](v2_20261028_host_full_final/quality_report.json): full bounded host scan; its pure normalization counts agree with the later Spark run. Identity conflict enrichment belongs to Spark history, so the host-only quarantine has 70 rows rather than 11,151.

### Acceptance results

| Criterion | Result | Evidence / denominator |
|---|---|---|
| Exact 22-field products | PASS | Explicit schema, 93,334 valid records checked, synthetic nonempty current projection |
| Taxonomy 9/43 integrity | PASS | Frozen taxonomy IDs and configuration validation; does not certify all classification rules |
| Atomic dictionary and 54-ID compatibility | PASS | 73 definitions, 54 retained IDs; compatibility/relationship tests |
| Raw specifications preservation | PASS | 93,334/93,334 valid observations; 5,322 emitted raw-value paths; invalid originals retained |
| NULL/missing/numeric semantics | PASS | 4,371/4,371 NULL specifications, exact Decimal contracts, rejection without rounding |
| Reproducibility and idempotence | PASS | Same real snapshot after repeat, 178 skipped files, 0 pending |
| Identity/history gates | PASS | 93,334 valid history rows, zero unverified current; synthetic conflicts/chronology/current tests |
| Conflicting observations quarantined | PASS | 11,081 conflicts plus 70 invalid; independent listings survive synthetic conflict test |
| Supplier and unit reconciliation | PASS | 6 suppliers, 72 registry entries, 61 with verified data; 178 file counts reconciled |
| Source normalization coverage reporting | PASS | Measured 5,322 values / 1,901 observations; per-source/unit CSVs, no coverage target invented |
| Classification metric validity | PASS | Independent confirmed 327 labels, 120 specific prediction pairs, 207 abstentions, 0 diagnostic denominator |
| Attribute semantic accuracy | NOT_MEASURABLE | 0 independently confirmed expected-value/unit pairs |
| Guard-only match / parser-success rates | NOT_MEASURABLE | No separate all-attempt denominator instrumented; emitted-value counts are not these rates |
| Actual verified supplier chronology accuracy | NOT_MEASURABLE | No independently verified supplier identity policies; real events remain review/conflict |
| Isolated atomic publication and read-back | PASS | One owned test table/snapshot; 93,760 hashes, old synthetic snapshot readable |
| Existing resource limits and source safety | PASS | Sequential cluster jobs, exact caps/JAR preflights, original and copied input hash checks |

Host/unit verification: **18 v2 tests PASS**, **12 existing G0 tests PASS**. ASUS distributed verification: **5 tests PASS**. Python/PowerShell syntax and frozen evidence hashes PASS. Successful representative/full validation, publish, repeat and independent postflight all executed. No claim that semantic accuracy or business readiness has passed is made.

## Reproduce

On the workspace host, PowerShell, from `D:\lakehouse-pipelines`:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s silver-pilot/silver/v2/tests -p 'test_*.py' -v
.\.venv\Scripts\python.exe -m unittest discover -s silver-pilot/validation/g0 -p 'test_*.py' -v
.\.venv\Scripts\python.exe silver-pilot/silver/v2/build_config.py
.\.venv\Scripts\python.exe silver-pilot/silver/jobs/silver_v2.py --output silver-pilot/reports/host_full_NEW --export-preview
.\.venv\Scripts\python.exe silver-pilot/silver/v2/package_snapshot.py --output silver-pilot/reports/asus_bundle_NEW.zip
ssh admin@192.168.194.252
```

Credentials are entered interactively and are not stored in source, reports or scripts. Existing output names are rejected. To stage a fresh bundle, copy the ZIP to a new Windows directory, verify its SHA256, expand it, and copy its contents into a new `/lakehouse/silver_v2_*` directory shared by master and worker. Grant write access only to that new output directory; never change original mounts, Compose or resource limits. The successful existing stage can be reused with unique run names and the same versioned code/config.

Commands actually executed on ASUS (run names must be changed for another execution):

```powershell
$launcher='D:\AiNguyen_app\silver_v2_20261028\patch_e\silver-pilot\run_v2_asus.ps1'
powershell -NoProfile -ExecutionPolicy Bypass -File $launcher -Action Representative -StageRoot /lakehouse/silver_v2_20261028_a -RunName representative_20261029_e
powershell -NoProfile -ExecutionPolicy Bypass -File $launcher -Action Contracts -StageRoot /lakehouse/silver_v2_20261028_a -RunName contracts_20261029_e
powershell -NoProfile -ExecutionPolicy Bypass -File $launcher -Action Full -StageRoot /lakehouse/silver_v2_20261028_a -RunName full_20261029_e
powershell -NoProfile -ExecutionPolicy Bypass -File $launcher -Action Publish -StageRoot /lakehouse/silver_v2_20261028_a -RunName publish_20261029_e
powershell -NoProfile -ExecutionPolicy Bypass -File $launcher -Action Repeat -StageRoot /lakehouse/silver_v2_20261028_a -RunName repeat_20261029_e
```

The launcher performs resource preflight before every action. The lower-level command it executes for publication is:

```powershell
docker exec -e PYTHONPATH=/lakehouse/silver_v2_20261028_a/repo/silver-pilot/silver -e PYTHONDONTWRITEBYTECODE=1 -e SILVER_V2_EXPECTED_MASTER=spark://spark-master:7077 -e SILVER_V2_TEST_OUTPUT=/lakehouse/silver_v2_20261028_a/output asus-spark-iceberg-spark-master-1 /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1536m --executor-cores 2 --total-executor-cores 2 --conf spark.ui.enabled=false --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executorEnv.PYTHONPATH=/lakehouse/silver_v2_20261028_a/repo/silver-pilot/silver /lakehouse/silver_v2_20261028_a/repo/silver-pilot/silver/jobs/silver_v2.py --spark --spark-master spark://spark-master:7077 --repo-root /lakehouse/silver_v2_20261028_a/repo --output /lakehouse/silver_v2_20261028_a/output/publish_NEW --warehouse file:///lakehouse/silver_v2_20261028_a/output/warehouse --namespace silver_v2_test_20261028 --write-iceberg
```

Use the launcher for preflight; omit `--write-iceberg` for read-only validation, and add `--representative --export-preview` for representative previews. A code/config fingerprint change requires a new test namespace rather than silently changing an owned publication.

Independent validator command actually executed, after a successful launcher `-Action Preflight -RunName postflight_20261029_e`:

```powershell
docker exec -e PYTHONPATH=/lakehouse/silver_v2_20261028_a/repo/silver-pilot/silver -e PYTHONDONTWRITEBYTECODE=1 asus-spark-iceberg-spark-master-1 /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1536m --executor-cores 2 --total-executor-cores 2 --conf spark.ui.enabled=false --conf spark.executorEnv.PYTHONPATH=/lakehouse/silver_v2_20261028_a/repo/silver-pilot/silver /lakehouse/silver_v2_20261028_a/output/v2_postflight_20261029_c.py --repo-root /lakehouse/silver_v2_20261028_a/repo --output /lakehouse/silver_v2_20261028_a/output/postflight_20261029_e --warehouse file:///lakehouse/silver_v2_20261028_a/output/warehouse --namespace silver_v2_test_20261028
```

The staged validator is byte-identical to `silver-pilot/validation/v2_postflight.py` (SHA256 `b0370ec09fc68bf9e08f66babeeeb2eca47ebb955dd6ac31dda6dba67d4361ad`). For another run, transfer that file to a fresh staging script path and use a new output name. The validator only reads Iceberg and Bronze; it writes reports to its new output directory.

## Remaining review requirements

1. Establish independent supplier identity stability/uniqueness policies before publishing any current product. Review the 11,081 URL conflict observations individually.
2. Confirm attribute labels **and expected values/units** independently; all unconfirmed labels stay pending. No attribute semantic accuracy claim is currently possible.
3. Review additional source aliases and composite variants before enabling new atomic bindings. Scope new batches/adapter versions explicitly rather than extending profiled-file approvals by similarity.
4. Improve and independently validate FPT product-section extraction; obtain verified data for the 11 missing units. Do not promote diagnostic files.
5. Expand taxonomy evidence and confirmed fixtures across the 43 subcategories. The 86,008 UNKNOWN observations and sparse attribute coverage are material limitations, not successful normalization claims.
6. Decide a reviewed policy for rating precision/scale instead of silently rounding the 70 rejected observations. This implementation preserves the existing precision contract.

There was no production deployment or automatic source-policy/ground-truth approval.
