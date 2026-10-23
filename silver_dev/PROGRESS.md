# Silver development execution ledger

## Current user direction — learning before Silver design

2026-10-22: user asked to run the open-source tools and understand them visually before giving design feedback, selecting **Spark + Iceberg first**. C/D business implementation is deferred pending that feedback. Learning profile: `compose.lab.yaml`, launcher `python -B -m silver_dev.lab shell`, walkthrough `learning/README.md`. It uses its own runtime/warehouse and localhost Spark UI. This does not alter the passed headless B profile.

## Authorization

2026-10-21: user explicitly approved the Checkpoint A environment/implementation proposal. B configuration, dependency download and dev-only build/smoke are authorized. No repeat environment approval is needed. Physical memory gates still apply; approval does not demonstrate headroom. User said they will free RAM and notify.

## Completed

- [x] Resolve official image tag to image index digest and linux/amd64 platform digest.
- [x] Pin image and Iceberg artifact versions/checksums.
- [x] Fetch/verify exact JAR into isolated vendor directory.
- [x] Create separate Dockerfile/Compose, explicit local catalog/Spark/logging config and read-only pilot input list.
- [x] Implement host write allowlist, source hashing, resource preflight, single-job lock and guarded build/smoke commands.
- [x] Add and run 14 host unit tests; no skipped or disabled tests.
- [x] Render actual Docker Compose config and validate required mounts/resources/security.
- [x] Prepare real Spark/Iceberg synthetic smoke test; distinguish unexecuted code from runtime evidence.
- [x] 2026-10-22: initial host and WSL memory checks passed; image built in 37.12 seconds, 57 source/control/code files unchanged.
- [x] 2026-10-22: after build, attempted guarded smoke launch and observed a bounded 3-minute resource wait (13 samples); all stayed below the unchanged 4 GiB host threshold. No smoke container was created. Post-wait baseline check still matches all 57 files. Resource diagnosis identified a Lenovo Vantage process at 2,286.9 MiB working set at the time of that probe; user said they would close it and notify. Do not treat that reply alone as proof of sufficient memory.

## Checkpoint B verification

- [x] At least 4 GiB host and WSL available memory measured before final smoke; C/D physical free space and Docker virtual filesystem free space checked. Exact host backing-VHD path remains a documented unknown.
- [x] Build the digest-pinned derived image and record image ID/build evidence: `reports/20261022T103221Z_ce20a70b/build.json`.
- [x] Verify actual Python/Java/Spark/Scala/Hadoop/Iceberg runtime versions: `reports/20261022T104722Z_ff94ff5d/smoke.json`.
- [x] Execute initial synthetic Iceberg create/write/read/MERGE/rerun/schema-evolution smoke.
- [x] Record initial cgroup memory/runtime, snapshots and post-run input integrity: 15.69 seconds, 785.62 MiB peak, 57 source/control/code files unchanged.
- [x] Rerun runtime smoke after loopback hostname fix: `reports/20261022T105351Z_770ec0b9`, 15.17 seconds / 778.52 MiB peak, no hostname error. 14 host tests pass; selected source baseline unchanged.
- [x] Review B results and write `CHECKPOINT_B_RESULTS.md`; C implementation has not started.
- [x] Disclose separately approved one-time WSL clean page-cache reclamation with zero running containers; no persistent config edit or guard reduction.

## Later scope

C: approved observation contract and HH laptop adapter on 279 real records. D: full accounting/lineage/idempotency/interruption/schema/safety integration. dbt follows successful Spark/Iceberg tests. Ubuntu/Ozone/DAG changes remain separately gated.

Historical audit reports and root crawler task plan remain unchanged. No Git commit was made; this workspace already has unrelated uncommitted changes and `.git` is outside the approved write scope.

## Portable Windows learning bundle — 2026-10-22

User is moving to a borrowed 16 GB Windows + Docker Desktop machine. Prepared `portable/spark_iceberg_lab_windows_20261022.zip` (41,837,988 bytes, 24 files) with the pinned image build context/JAR, 3 read-only HH laptop JSONLs (279 observations), SQL exercises, Vietnamese walkthrough and a PowerShell launcher. No full data copy, crawler state, credentials, existing warehouse or production services. Original Silver design remains deferred.

19 host tests passed. New portable test verifies relocation into a path containing spaces, matching SHA256s, row counts and rejection of modified input. Standalone Docker Compose rendered successfully with internal network, localhost-only 4040, matching hostname resolution and binds inside the bundle. ZIP CRC and extracted `lab.ps1 verify` passed; all 57 baseline source files unchanged. Evidence: `reports/portable_20261022/`.

ZIP SHA256: `f0ba2e12f68bdb9fb282d39a6cf69ed96f7a637cd6d285db928c42d95a406efb`.

No portable build or interactive Spark UI/SQL session was executed on the new machine: no access is available. On that machine, open Docker Desktop (Linux containers / WSL 2), extract the ZIP and run `lab.ps1 doctor`, `build`, `shell` as documented. The unchanged 4 GiB available host/WSL gates apply; 16 GB installed RAM alone does not demonstrate headroom. Custom Docker disk-image drive free space still needs checking by the user.
