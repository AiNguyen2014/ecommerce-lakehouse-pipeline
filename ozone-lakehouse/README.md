# Apache Ozone lakehouse

Apache Ozone là object store S3-compatible của lakehouse. Compose triển khai
SCM, OM, Datanode và S3 Gateway trên network `lakehouse-network`.

## Chuẩn bị và chạy

```powershell
docker network create lakehouse-network
docker volume create ozone_scm_metadata
docker volume create ozone_om_metadata
docker volume create ozone_dn_metadata
docker volume create ozone_dn_hdds
Copy-Item .env.example .env
# Điền credentials vào .env
docker compose up -d
docker compose ps
```

Dừng stack bằng `docker compose down`. Không xóa volume metadata nếu cần giữ
cluster hiện tại. S3 Gateway ở `http://localhost:9878`, OM ở
`http://localhost:9874` và SCM ở `http://localhost:9876`.

## Bucket

| Bucket | Dữ liệu |
|---|---|
| `lakehouse-bronze` | JSONL crawler, manifest và marker hoàn tất. |
| `lakehouse-silver` | Iceberg warehouse Silver v2 qua O3FS. |
| `lakehouse-gold` | Iceberg warehouse Gold v1 và publication lock. |

Ozone phải chạy trước Airflow transfer và Spark Silver/Gold. File `.env` không
được commit.
