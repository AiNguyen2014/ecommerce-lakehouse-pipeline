import os
import json
from pathlib import Path
from collections import Counter

import psycopg
from psycopg.types.json import Jsonb

from dotenv import load_dotenv

load_dotenv(r"D:\lakehouse-pipelines\TLCN\.env")

SNAPSHOT_ID = 3270673884061562355
DATA_DIR = Path(
    r"D:\lakehouse-pipelines\gold-pilot\reports"
    r"\gold_supabase_snapshot_3270673884061562355"
)

EXPECTED = {
    "dim_category": 73,
    "dim_date": 6,
    "dim_product": 26299,
    "dim_product_group": 24732,
    "dim_retailer": 6,
    "fact_product_listing": 97821,
    "fact_product_rating": 97821,
    "fact_product_specification": 307868,
    "product_listing": 26299,
}

files = sorted(DATA_DIR.glob("part-*.json"))
if not files:
    raise SystemExit(f"Không tìm thấy part-*.json trong {DATA_DIR}")

counts = Counter()

db_url = os.getenv("SUPABASE_DB_URL") or os.getenv("DATABASE_URL")
if not db_url:
    raise SystemExit("Trong .env chưa có SUPABASE_DB_URL hoặc DATABASE_URL")

with psycopg.connect(db_url) as conn:
    with conn.cursor() as cur:
        # Chỉ xóa lần nạp cùng snapshot khỏi staging; không xóa bảng production.
        cur.execute(
            "DELETE FROM etl.gold_publication_stage "
            "WHERE gold_snapshot_id = %s",
            (SNAPSHOT_ID,),
        )

        copy_sql = """
            COPY etl.gold_publication_stage
              (gold_snapshot_id, dataset_name, row_key,
               policy_hash, source_snapshot_id, payload)
            FROM STDIN
        """

        with cur.copy(copy_sql) as copy:
            for file_path in files:
                with file_path.open("r", encoding="utf-8") as f:
                    for line in f:
                        if not line.strip():
                            continue

                        row = json.loads(line)
                        dataset = row["dataset_name"]
                        payload = json.loads(row["payload_json"])

                        copy.write_row((
                            SNAPSHOT_ID,
                            dataset,
                            row["row_key"],
                            row["policy_hash"],
                            int(row["source_snapshot_id"]),
                            Jsonb(payload),
                        ))
                        counts[dataset] += 1

        if dict(counts) != EXPECTED:
            raise RuntimeError(
                "Số dòng staging không khớp Gold. "
                f"Nhận được: {dict(counts)}"
            )

        cur.execute(
            """
            SELECT dataset_name, COUNT(*)
            FROM etl.gold_publication_stage
            WHERE gold_snapshot_id = %s
            GROUP BY dataset_name
            ORDER BY dataset_name
            """,
            (SNAPSHOT_ID,),
        )
        print("Đã nạp staging:")
        for dataset, count in cur.fetchall():
            print(dataset, count)

print("Staging load thành công; chưa thay dữ liệu các bảng public.")