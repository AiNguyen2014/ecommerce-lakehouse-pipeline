# Silver RC candidate D — Final Acceptance Runbook (run on the ASUS lab)

Goal: take candidate D from **PENDING FINAL ASUS ACCEPTANCE** to **ACCEPTED** on the
existing snapshot `7448189208868535945` (fingerprint `7e5474af57ca`, namespace
`silver_v2_test_rc_7e5474af57ca`), as-is. These are the 4 remaining steps that cannot
run inside the agent VM (they need the pinned Docker/Spark+Iceberg lab).

Copy-paste PowerShell on the lab host. Lab must already have: the two pinned
containers, the `iceberg-spark-runtime-3.5_2.12-1.10.0.jar` (SHA `70f94718...`),
stage root `/lakehouse/silver_v2_rc_20261030_d`, and >=4 GiB free Windows RAM.

## Prereq — stage + protect (one-time; re-run only if the stage was cleared)

`stage_d.ps1` expands `RC_candidate_d.zip`, writes `baselines.json`, verifies staged
hashes + policy fingerprint, then runs Preflight. `Protect` captures the
protected-warehouse baselines that Postflight later re-compares.

```powershell
$env:SILVER_SPARK_MASTER_CONTAINER = "asus-spark-iceberg-spark-master-1"
$env:SILVER_SPARK_WORKER_CONTAINER = "asus-spark-iceberg-spark-worker-1"
$env:SILVER_SPARK_MASTER_URL       = "spark://spark-master:7077"
$env:SILVER_SPARK_DRIVER_HOST      = "spark-master"
$env:SILVER_SPARK_STATUS_URL       = "http://localhost:8080/json/"

cd <path-to>\silver-pilot\reports\RC_20261030

# 0. Stage  (skip if /lakehouse/silver_v2_rc_20261030_d/repo already exists & verified)
powershell -File stage_d.ps1 -Archive .\RC_candidate_d.zip `
          -EnvironmentConfig .\asus_test_environment.json `
          -StageRoot /lakehouse/silver_v2_rc_20261030_d

# 1. Protect  (REQUIRED before Postflight — writes protected_warehouses_before.json)
powershell -File run_d.ps1 -Action Protect -RunName d_protect_a
```

`Protect` succeeds only if the two protected warehouses (`original_v2`, `P3`) are
present and unchanged at their `/lakehouse/...` paths.

## The four acceptance steps (each needs a FRESH RunName; never overwrite)

> **Critical gotcha:** `collect_d.py` reads the postflight report from the HARDCODED
> path `output/d_postflight_a/RC_postflight_report.json`. So step A MUST use
> `-RunName d_postflight_a` exactly, or evidence collection cannot find it.

### A. Postflight — independent readback vs protected P3/raw/ledger
```powershell
powershell -File run_d.ps1 -Action Postflight -RunName d_postflight_a
```
Pass = `RC_postflight_report.json` status `PASS_LOCAL_RC`, protected warehouses
unchanged, expected current = 3.

### B. Inspect — snapshot-pinned bounded previews
```powershell
powershell -File run_d.ps1 -Action Inspect -RunName d_inspect_a
```
Pass = `current_products` preview count matches published count (3), previews
tagged preview-not-truth.

### C. LowMemoryReadOnly — 4 GB profile (driver 768m / executor 1g / 1 core)
```powershell
powershell -File run_d.ps1 -Action LowMemoryReadOnly -RunName d_lowmem_a
```
Pass = full read-only corpus completes on the lower-heap profile. Do NOT run dbt
Docs / Trino / Ozone co-located checks in the same window on a VM under 6 GB.

### D. Evidence collection (last, after A-C all pass)
```powershell
$stage = "/lakehouse/silver_v2_rc_20261030_d"
docker exec asus-spark-iceberg-spark-master-1 python3 `
  "$stage/repo/silver-pilot/reports/RC_20261030/collect_d.py" --stage $stage
```
Produces `RC_ASUS_evidence_d.zip` + `collection_integrity.json` and prints the
archive SHA256.

## OOM gate — mandatory after EVERY Spark step (A, B, C)
```powershell
grep -Ei 'OutOfMemoryError|GC overhead' .\reports\asus_runs\d_postflight_a.log
grep -Ei 'OutOfMemoryError|GC overhead' .\reports\asus_runs\d_inspect_a.log
grep -Ei 'OutOfMemoryError|GC overhead' .\reports\asus_runs\d_lowmem_a.log
```
All three must return NOTHING. Exit code 0 alone is NOT acceptance.

## Send back to the agent (so it can close step 5 + flip the report)
Copy out of the lab and share:
1. `RC_ASUS_evidence_d.zip` (+ the SHA256 `collect_d.py` printed)
2. `output/d_postflight_a/RC_postflight_report.json`
3. `output/d_inspect_a/` inspect report
4. `output/metrics/{d_postflight_a,d_inspect_a,d_lowmem_a}/{master,worker}.summary.json`
5. the three `asus_runs/*.log` tail-20 + the OOM-grep results
6. `output/evidence_collection_a/collection_integrity.json`

On receipt the agent verifies `collection_integrity.json` PASS, confirms postflight
`PASS_LOCAL_RC` + snapshot `7448189208868535945` + zero OOM, then flips
`RC_ACCEPTANCE_REPORT.md` Status to ACCEPTED and links the evidence archive.

Order: Protect -> A -> B -> C -> D. D only after A-C all pass.
