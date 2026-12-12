# TLCN legacy Supabase loader

TLCN là phần tích hợp cũ dùng để export và nạp Silver/Gold vào Supabase cho
WebUI. Kiến trúc production hiện đã chuyển sang NeonDB, vì vậy các file trong
thư mục này không còn là đường chạy serving chính.

| File | Trạng thái |
|---|---|
| `load_to_supabase.py` | Loader Supabase cũ. Deprecated. |
| `load_gold_to_supabase.py` | Nạp Gold vào Supabase cũ. Deprecated. |
| `silver_to_supabase.py` | Nạp Silver vào Supabase cũ. Deprecated. |
| `outputs/` | Export và report lịch sử để đối chiếu/migrate. Không dùng làm input Airflow production. |

Đề xuất giữ thư mục này tạm thời với nhãn legacy trong một release để đối
chiếu dữ liệu Supabase cũ. Sau khi WebUI xác nhận NeonDB đã đầy đủ dữ liệu và
không còn import module TLCN, chuyển thư mục sang archive hoặc xóa bằng một
commit riêng. Không thêm credentials Supabase mới.
