# Local Silver development — Checkpoint B

**Windows machine transfer (2026-10-22):** use the standalone [portable ZIP](portable/spark_iceberg_lab_windows_20261022.zip) and its [Vietnamese launch guide](portable/spark_iceberg_lab_windows_20261022/README.md). This bundle includes the 3 Bronze inputs and JAR; the new host needs Docker Desktop/PowerShell, not the old repository or Python venv. Package verification: [report](reports/portable_20261022/package-verification.json). Interactive runtime on the new machine remains unverified.

**Current direction:** the user wants to explore Spark + Iceberg visually before making Silver design decisions. Start with the [Vietnamese hands-on walkthrough](learning/README.md) and `python -B -m silver_dev.lab shell`; new learning runtime/UI verification status is in [learning/STATUS.md](learning/STATUS.md). Production Silver transformation is deferred until user feedback.

Separate development project approved by the user on 2026-10-21. Production crawler, Airflow, transfer, `.env` and historical EDA reports are not modified. Original audit/proposal: `../eda/reports/silver_design_20261021/README.md`.

## Current status

- Image index and linux/amd64 image manifest resolved; Dockerfile pins the platform digest.
- Iceberg runtime 1.10.0 downloaded to `vendor/` and verified against published SHA-256 and SHA-512 (47,130,096 bytes).
- Rendered Docker Compose configuration passed explicit mount/resource/security validation.
- 14 host unit tests passed, including low-RAM launch rejection, input hash changes, redirected output paths, concurrent-job lock and loopback-only hostname mapping.
- **Image build passed on 2026-10-22 in 37.12 seconds.** Evidence: `reports/20261022T103221Z_ce20a70b/build.json`; base image digest and dependency checksums remained pinned.
- **Initial Spark/Iceberg runtime smoke passed on 2026-10-22** in 15.69 seconds with peak cgroup memory 785.62 MiB. It verified actual versions, read-only inputs, synthetic Iceberg write/read/MERGE rerun and additive schema evolution. Evidence: `reports/20261022T104722Z_ff94ff5d/smoke.json`.
- Post-fix smoke also passed: `reports/20261022T105351Z_770ec0b9/smoke.json`, 15.17 seconds / 778.52 MiB peak. Stable loopback hostname resolves the startup logging error while external networking remains disabled. The unchanged 4 GiB gate remains active.

Actual execution status lives in timestamped `reports/<run>/`; measured results, warnings and the separately approved one-time WSL clean-cache reclamation are disclosed in [CHECKPOINT_B_RESULTS.md](CHECKPOINT_B_RESULTS.md). Runtime measured Python 3.10.12, Java 17.0.18+8, Spark/PySpark 3.5.7, Scala 2.12.18, Hadoop 3.3.4 and Iceberg 1.10.0. The original 279 Bronze records are only bound/read/hashed during B; Silver transformation belongs to C.

## Commands

Run from repository root on Windows, with Docker Desktop already running:

```powershell
.venv/Scripts/python.exe -B -m unittest discover -s silver_dev/tests -v
.venv/Scripts/python.exe -B -m silver_dev.manage validate
.venv/Scripts/python.exe -B -m silver_dev.manage preflight
.venv/Scripts/python.exe -B -m silver_dev.manage dependencies
.venv/Scripts/python.exe -B -m silver_dev.manage build
.venv/Scripts/python.exe -B -m silver_dev.manage smoke
```

On Linux, use a supported Python 3 host interpreter with the same `-B -m ...` commands; business/runtime paths remain container paths. Docker access and read-only host/WSL resource probes may need the appropriate host permissions. Do not install PySpark/dbt into the crawler venv.

The manager uses an explicit Compose file/project and disables default `.env` loading. `validate` creates only development directories and renders config; it does not create a container. `build` and `smoke` first require at least 4 GiB host available physical RAM, 15 GiB free space on the checked workspace/system drives, and on Windows at least 4 GiB WSL MemAvailable. These are conservative pilot gates, not measured Spark requirements. A custom Docker backing-disk location still needs free-space verification; preflight records this limitation. Do not run Docker commands directly to bypass guards.

`dependencies` only streams the exact locked JAR into dev vendor, verifies its two checksums and leaves a diagnostic `.part` if download/verification fails. No pip packages are needed for B. Build/runtime/dependency operations share a process lock. No production containers or images are cleaned up. Build and smoke console logs rotate at 10 MiB with three backups under the run report.

## Isolation

- One non-root job service, `local[2]`, 2 CPUs, 2 GiB driver heap, 3.5 GiB container memory/swap-total cap.
- Root filesystem read-only, capabilities dropped, no-new-privileges, network disabled, no ports, no Docker socket or production credentials.
- `code/`, `config/` and three explicit Bronze files are read-only binds with host auto-creation disabled.
- Only `runtime/`, `reports/` and the `/tmp` alias into `runtime/tmp` are writable. HOME, JVM/Python temp, Spark local/warehouse/events/Ivy and logs point into dev.
- No full repository/data mount. 57 explicitly enumerated immutable source/control/code files are rechecked against Checkpoint A baseline, including all selected pilot input/control descriptors. This is not a hash audit of all active raw/cache/queues.
- Docker owns image layers, build cache and engine metadata outside the workspace; this infrastructure exception was included in the approved plan. No global Docker/WSL configuration is changed.

Never mount a source directory writable, create a production catalog, or change Ozone bucket defaults. Do not stop/restart Airflow or WSL to obtain memory automatically. Unknown JVM/mount behavior must fail smoke rather than cause a weakened test.

## Smoke test scope

`code/smoke.py` is an executable unittest submitted through the actual Spark launcher. It checks runtime versions, actual cgroup CPU/memory limits, Spark action, read-only mount flags and all three input file hashes/line counts. It creates a new run-specific local Hadoop-catalog namespace and a **synthetic** Iceberg table, checks decimal zero vs null and nested raw JSON preservation, executes insert-only SQL MERGE twice, checks logical count remains three, adds a nullable column and reads snapshot metadata. This does not implement production Silver idempotency or all required retry scenarios.

Each run keeps its namespace/warehouse evidence. No automatic warehouse cleanup. Review `smoke.json`, `source-integrity.json`, event logs and rotating console/Spark logs before moving to C. A failed test exits nonzero; do not hide failures or update expected versions merely to match an unexpected image.

## Dependency evidence

Pins: `config/dependencies.lock.json`. The base manifest was resolved with `docker buildx imagetools inspect`; its official source revision is `2ebf694ad45fee6f4beeeb4204bcdb01d73c988f`. JAR checksums were read from Maven Central alongside the artifact, not guessed.

- [Official Spark 3.5.7 image source](https://github.com/apache/spark-docker/tree/master/3.5.7/scala2.12-java17-python3-ubuntu)
- [Spark 3.5.7 configuration](https://spark.apache.org/docs/3.5.7/configuration.html)
- [Iceberg artifact metadata](https://central.sonatype.com/artifact/org.apache.iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0)
- [Iceberg catalog configuration](https://iceberg.apache.org/docs/1.10.0/spark-configuration/)
- [Iceberg Spark SQL writes/MERGE](https://iceberg.apache.org/docs/1.10.0/spark-writes/)
- [Docker Compose service isolation settings](https://docs.docker.com/reference/compose-file/services/)

No dbt, Ozone, REST catalog, Ubuntu deployment or production-readiness claim at B. Those remain later separately validated work.
