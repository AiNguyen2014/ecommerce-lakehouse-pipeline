# Checkpoint B build evidence — 2026-10-22

## Completed

- Host pre-build available memory: 4,517,912,576 bytes (4.21 GiB).
- WSL pre-build available memory: 6,402,293,760 bytes (5.96 GiB).
- Build: passed in 37.124 seconds, exact base manifest digest and Iceberg runtime checksum verified.
- Derived image ID returned by Docker: `sha256:d756148701bfd66f3764d46ef5cc4a12543a8e3dc6c0c39d20a01eafcf452985`.
- Post-build source-integrity check: 57 explicitly enumerated immutable source/control/code files match Checkpoint A baseline.

See `build.json`, `console.log` and `source-integrity.json` in this directory.

## Runtime remains pending

The subsequent smoke launch was blocked by the unchanged 4 GiB Windows available-memory gate before creating a container. Its first post-build measurement was 2,723,479,552 bytes (2.54 GiB). A read-only WSL memory probe observed about 2.77 GiB cached file pages and 5.88 GiB MemAvailable. This suggests file-cache allocation contributes to the host-memory reduction, but does not prove all changes were caused by Docker.

No WSL restart, drop-caches command, global configuration change, production container change or threshold reduction was performed. Natural memory reclamation is being observed. The precise configured reclamation policy has not been independently verified; documentation defaults do not establish the effective machine policy.

No Spark/Iceberg create/write/read/MERGE test or Silver transformation has passed merely because the Docker build passed. Runtime test status and resource measurements must be reported separately.
