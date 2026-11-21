# TLCN — loaders Gold/Silver → Postgres (Supabase)

Tầng **serving** của pipeline: đưa dữ liệu đã publish (Gold/Silver) vào
Postgres/Supabase cho WebUI + AI recommendation.

## File

| File | Vai trò |
|---|---|
| `load_gold_to_supabase.py` | Loader hiện hành: 9 bảng catalog WebUI từ `gold_frames.json`, TRUNCATE RESTRICT child→parent, **allowlist cứng** + guard bảo vệ 3 bảng AI (`product_embeddings`, `recommendations`, `webui_events`) |
| `load_to_supabase.py` | Loader legacy (thể hiện sự kế thừa) |
| `silver_to_supabase.py` | Loader Silver (thử nghiệm) |
| `outputs/gold_source_supabase_frames_v1/` | CSV frames theo dataset (artifact, gitignore) |

## Chạy

```powershell
# frames: lấy từ gold_frames.json của lần publish Gold
# (gold-pilot/gold/v2/gold_spark.py ghi cùng report)
$env:SUPABASE_DB_URL = 'postgresql://...:6543/postgres'
python TLCN\load_gold_to_supabase.py --out TLCN\outputs\gold_source_supabase_frames_v1 --truncate-webui
```

## An toàn

- Chỉ ghi đúng 9 bảng WebUI theo `LOAD_ORDER` (dims trước, facts sau).
- TRUNCATE theo `TRUNCATE_ORDER` (child→parent, `RESTRICT`) — không bao giờ
  chạm bảng AI (guard `_guard_allowlist` từ chối chạy nếu allowlist bị sửa).
- Keys là TEXT SHA-256 từ Gold export (không dựa vào DB identity).

Schema + migration: [`docs/supabase_webui_schema.sql`](../docs/supabase_webui_schema.sql),
[`docs/supabase_gold_v1_migration.sql`](../docs/supabase_gold_v1_migration.sql).
