# Tasks tối ưu crawler

Giai đoạn 2 đã được xác nhận và hoàn tất. Chờ xác nhận giai đoạn 2b.
Tham chiếu [plan.md](plan.md) và [kết quả](../docs/crawler_phase2_results.md).

- [x] T0: đọc rules, rà soát bảy crawler và DAG; ghi bảng so sánh và vị trí tăng RAM.
- [x] T0b: đề xuất layout common, thứ tự sửa và acceptance criteria.
- [x] Gate 0: người dùng xác nhận giai đoạn 1 và layout common.
- [x] T1: config/CLI contract cho CellphoneS; unit test category inventory, one-category, dry-run.
- [x] T2: config/CLI Phong Vũ và FPT Shop, từng nguồn riêng; không đổi extraction.
- [x] T3: config/CLI Hoàng Hà, Phúc Anh, Thuận Computer, từng nguồn riêng.
- [x] T4: eBay one-marketplace/keyword category và src.main shim; giữ budget chung.
- [x] Gate 1: người dùng xác nhận triển khai giai đoạn 2.
- [x] T5: streaming writer/atomic finalize, category markers, schema tests.
- [x] T6: host lock/process-tree RSS/free disk guard, resource failure tests.
- [x] T7: streaming orchestration CellphoneS và bounded browser checkpoints.
- [x] T8: streaming orchestration FPT Shop/Phong Vũ, navigation được xác minh.
- [x] T9: streaming orchestration ba nguồn HTTP mới, page-range và disk dedup.
- [x] T10: streaming eBay, disk candidate/detail queue, budget stop/status.
- [x] Gate 2a: đo trước/sau các nguồn tuần tự (eBay offline), thử lock/guard/crash; báo cáo 88 tests đạt.
- [ ] Gate 2: người dùng xác nhận triển khai giai đoạn 2b.
- [ ] T11: outbox local và env profiles; không gửi dữ liệu hoặc đổi cấu hình host.
- [ ] Gate 2b: test VM offline/free disk; xác nhận giai đoạn 3.
- [ ] T12: SQLite committed/pending/run ledger và replay protocol.
- [ ] T13: volatile hash/detail refresh cho sáu nguồn Việt Nam.
- [ ] T14: eBay revision incremental, null revision handling và shared quota.
- [ ] T15: incremental/idempotency/crash tests tại output/marker/state boundaries.
- [ ] Gate 3: báo cáo 0-change/1-change/retry recovery; xác nhận giai đoạn 4.
- [ ] T16: atomic manifests, JSON summaries, exit codes, rotating logs.
- [ ] T17: README bảy nguồn và migration contract cho filenames/markers mới.
- [ ] T18: sequential bounded pilots, peak RSS metrics và regression checks.
- [ ] Gate 4: review điều kiện hoàn tất và báo cáo giới hạn thực tế.

DAG remediation, Ozone ship, Spark/dbt và delisting detection chỉ thêm task
khi có yêu cầu riêng; chưa nằm trong checklist triển khai này.
