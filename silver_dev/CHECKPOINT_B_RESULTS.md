# Checkpoint B — measured local runtime evidence

Date: 2026-10-22 (Asia/Bangkok). **Checkpoint B passed: build and post-fix runtime smoke verified.** No production deployment or real-record Silver transformation has been performed.

## Executed evidence

| Check | Actual result | Evidence |
|---|---|---|
| Digest-pinned image build | Passed; 37.124 seconds | `reports/20261022T103221Z_ce20a70b/build.json` |
| Python | 3.10.12 | `reports/20261022T105351Z_770ec0b9/smoke.json`, actual_runtime |
| Java | 17.0.18+8 | Same file |
| Spark / PySpark | 3.5.7 / 3.5.7 | Same file |
| Scala / Hadoop / Iceberg | 2.12.18 / 3.3.4 / 1.10.0 | Same file |
| Actual limits | 2 CPUs, 3.5 GiB memory limit | cpu.max / memory.max |
| Spark action | `range(10).count()` = 10 | Passed smoke assertions |
| Bronze mounts | Three inputs read-only; 93 lines each, all expected hashes match | read_only_bronze_checks |
| Iceberg create/write/read | Passed on synthetic table | table / synthetic row counts |
| Native evidence / decimal | Leading-zero string ID, raw nested JSON, zero and null preserved | Smoke assertions |
| SQL MERGE + same-input rerun | 2 initial rows -> 3 rows after new-ID merge; second merge still 3 | insert_only_merge_retry_passed |
| Snapshot metadata | Three append snapshots observed; logical count stayed correct | snapshots; retry may make another snapshot |
| Compatible schema change | Added nullable column; three prior rows have null | additive_schema_evolution_passed |
| Runtime | 15.170 seconds inside final Python smoke (not full launcher/build time) | wall_seconds |
| Peak container memory | 816,340,992 bytes = 778.52 MiB; 0 OOM/kill events | memory.peak / memory.events |
| Source integrity | 57 enumerated files match baseline before/after smoke | source-integrity.json |

The smoke is one integration test containing multiple actual assertions. It does not replace the full unit/PySpark/Iceberg pilot suite required at D. Synthetic rows are not the 279 Bronze observations. Zero/global catalog completeness and production readiness are not implied.

## Hostname finding and fix

Initial smoke passed but Log4j startup printed `UnknownHostException` for the generated container hostname under `network_mode: none`. This was not silently omitted: original console log is preserved. Development Compose now sets a stable hostname with an explicit **127.0.0.1** hosts entry; external networking remains disabled. A new runtime assertion checks self-hostname resolution. Host policy tests reject non-loopback mappings.

After this change, all **14 host tests passed**, actual rendered Compose validation passed, and a new container smoke **passed** under run `20261022T105351Z_770ec0b9`. Its console has no `UnknownHostException` or hostname startup error. Runtime assertion verified the hostname resolves to `127.0.0.1`, and network mode remained `none`. Original initial-run evidence remains under `20261022T104722Z_ff94ff5d` (15.691 seconds / 785.62 MiB peak); the final table above uses the post-fix run.

Warnings remaining in the final run: native Hadoop library unavailable (built-in Java fallback); Spark local directory overridden by the explicit environment variable; Netty using a generated MAC because the isolated container has only loopback. These did not fail the tested operations. Native performance/production networking remains unverified.

## Resource findings and scope limits

Image extraction and JVM activity were followed by lower Windows available-memory observations. WSL file cache and a large Lenovo Vantage process were observed in separate read-only probes; these working sets are not additive physical-RAM accounting or proof of a single cause. No processes were terminated by the agent; no WSL restart, persistent global settings change or threshold reduction occurred.

After an explicit additional approval request, a one-time `sync && echo 1 > /proc/sys/vm/drop_caches` was executed in Docker Desktop WSL **after verifying zero running containers**. This releases clean page cache; it was not added to the manager and is not automatic authorization for future repeats. Host available memory then measured 4,850,286,592 bytes. Final smoke preflight measured host 4,759,658,496 bytes and WSL 6,753,288,192 bytes. All existing 4 GiB gates were preserved. This intervention is disclosed because it is outside the dev workspace. Linux kernel guidance: [drop_caches](https://docs.kernel.org/admin-guide/sysctl/vm.html#drop-caches).

Docker data filesystem reported `/dev/sdd` at `/mnt/docker-desktop-disk` with ample virtual filesystem space; both C and D host drives were measured. The host path of Docker's backing virtual disk remains unverified; sparse virtual capacity alone is not physical backing space.

No interruption/commit-failure simulation, real Silver transformation, dbt execution, REST/Ozone/catalog integration or Ubuntu staging has run. Next scope is C (the approved HH laptop observation contract), followed by D. Local smoke success is not production readiness or evidence of full source support.
