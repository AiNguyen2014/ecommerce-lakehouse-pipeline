# Gold v1

Gold v1 đọc một Silver snapshot đã pin, tạo các dataset Iceberg phục vụ
serving và xuất report/audit. Publication production đi qua Spark/O3FS và
được Airflow điều phối.

`export/gold_to_supabase.py` là loader Supabase cũ. Vì serving đã chuyển sang
NeonDB, file này nên giữ ở trạng thái deprecated trong giai đoạn migration để
đọc lại export lịch sử. Không dùng nó trong DAG mới. Khi NeonDB được nghiệm
thu đầy đủ, có thể chuyển file và `gold_supabase/` vào `legacy/supabase/` hoặc
xóa trong một commit riêng.

Các module `export_gold_publication.py`, policy audit và snapshot inspection
phục vụ export/audit deterministic. Chúng không thay thế Gold Spark job.
