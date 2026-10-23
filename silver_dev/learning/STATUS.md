# Learning profile verification

Scope: user-requested Spark + Iceberg exploration before Silver decisions (2026-10-22). No new Silver business transformation has been implemented.

- Image reused from Checkpoint B; no package/image installation required.
- 18 host tests pass, including four learning-profile tests covering localhost-only UI, internal network, isolated runtime, source read-only mounts and RAM launch guard.
- Actual `docker compose config` for `compose.lab.yaml` renders successfully and passes the learning policy validator.
- Interactive SQL/Spark UI runtime verification has not yet run for this new profile. Host available RAM at the first check was approximately 1.26 GiB, below the unchanged 4 GiB requirement. The previous headless smoke pass is not treated as proof of this new UI profile.
- No Airflow/Ozone service was started, no persistent host/WSL setting changed and no source data modified.
- An actual attempt to run `lab check` at `2026-10-22T14:02:10Z` was blocked before Docker startup: 2,673,348,608 bytes (~2.49 GiB) host available RAM. Preflight evidence: `../reports/20261022T140210Z_16a11eaf/preflight.json`. All 57 scoped source/control/code hashes were rechecked unchanged after preparation.

Run `python -B -m silver_dev.lab check` from repository root when resources are available. A successful check must capture both expected SQL counts and an actual HTTP 200 from the live Spark SQL UI; its evidence is saved separately. Do not label this profile fully runtime-tested until that report exists.
