# Silver pipeline

Hai thế hệ Silver nằm trong thư mục này:

## Silver v2 — pipeline hiện hành (production)

**[`silver/v2/`](silver/v2/)**: chuẩn hóa Bronze (từ Ozone S3G hoặc file local)
về store nguyên tử trên Iceberg — 22 trường chuẩn, identity history,
quarantine, attribute dictionary v2, atomic publication kèm writer lock
(S3/O3FS). Chạy bằng Spark (local hoặc cluster O3FS trong `spark-o3fs/`).

| Component | Vai trò |
|---|---|
| `v2/core.py` | strict JSON, contract 22 trường, hash, pointer |
| `v2/inputs.py` / `v2/ozone_inputs.py` | discover/select units (file local / Ozone committed units), staging + commit guard |
| `v2/spark_pipeline.py` | Spark: normalize partitioned, verify, atomic store, incremental ledger |
| `v2/history.py` | identity events (VERIFIED / MULTIPLE_FIELDS_CHANGED / …) |
| `v2/publication.py` | atomic Iceberg publication + S3/O3FS writer lock, pinned-snapshot read |
| `v2/audit.py` | taxonomy evaluation, prepublication gates |
| `v2/config/silver_v2.json` | taxonomy + attribute dictionary v2 (regenerate bằng `build_config.py`) |
| `jobs/silver_v2.py` | CLI (local & `--spark`) |
| `tests/` | unit tests (core, inputs, ozone_inputs, compatibility) |

Chạy Silver v2 (Ozone/O3FS, production):
[docs/silver_v2_ozone_runbook.md](../docs/silver_v2_ozone_runbook.md) —
kèm lệnh spark-submit manual, DAG trigger, preflight gates và REPL query ad-hoc.

Kiểm thử host-side (không cần Docker):

```powershell
python -m unittest discover -s silver-pilot/silver/v2/tests
```

## Silver pilot v1 — prototype (legacy, không dùng production)

`silver/jobs/silver_pilot.py` + `normalizers/`: mẫu chạy thử ban đầu
(22 cột, unmapped specs, driver-parse ≤500 dòng, table tạm thời
`silver_local.silver_test.products_pilot` trên `file:///` warehouse).
Fixture thử: `pilot_input/synthetic.jsonl`. Giới hạn chi tiết trong
[silver/PLAN.md](silver/PLAN.md) và [silver/README.md](silver/README.md).

Không dùng v1 cho dữ liệu production; mọi run chính thức dùng v2.
