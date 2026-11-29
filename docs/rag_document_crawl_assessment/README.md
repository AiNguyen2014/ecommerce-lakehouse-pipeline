# Đánh giá khả thi: crawl bổ sung tài liệu RAG theo sản phẩm

**Ngày đánh giá:** 2026-11-27  
**Phạm vi:** một batch crawl bổ sung, chạy một lần; giữ nguyên toàn bộ dữ liệu catalog/offer đã crawl và đã xử lý.  
**Kết luận:** **Khả thi, nhưng không nên mở rộng crawler marketplace hiện tại để làm việc này.** Nên xây một pipeline tài liệu độc lập, lấy danh sách sản phẩm từ serving DB, crawl theo `product_key`, rồi chỉ đưa document đã xác minh mapping vào document store/RAG. Batch có thể chạy on-demand, không cần lịch Airflow.

## 1. Tóm tắt quyết định

| Nội dung | Đánh giá |
|---|---|
| Crawl một lần | Phù hợp. Chạy CLI/batch ID cố định, có manifest và report; không tạo DAG schedule. |
| Crawl theo sản phẩm | Phù hợp. Input là snapshot danh sách `product_key` + brand/model/category/product_url; không lấy offer làm đơn vị crawl. |
| Giữ dữ liệu cũ | Phù hợp. Không rebuild hoặc overwrite catalog/offer hiện hành. Batch mới có namespace/output riêng. |
| Không cần đủ mọi sản phẩm | Phù hợp. Sản phẩm không có nguồn hợp lệ được ghi `no_evidence`/quarantine, không làm hỏng batch. |
| Tài liệu manual/spec/warranty/review | Chưa có crawler/document pipeline tương ứng trong code hiện tại; cần triển khai mới. |
| Tái sử dụng crawler marketplace | Chỉ nên tái sử dụng runtime, HTTP/browser, guard, logging và manifest; không tái sử dụng schema 22 trường làm schema document. |
| Đưa vào serving DB hiện tại | Không nên ghi vào `catalog_product`, `catalog_offer`, `catalog_attribute`. Cần document store/index riêng, có khóa `product_key`. |

## 2. Những gì code hiện tại đã hỗ trợ

### 2.1 Catalog hiện tại đã có identity cần thiết

Gold/serving model đã tách product khỏi offer:

- `catalog_product.product_key` là khóa sản phẩm và có `category_code`, `brand`, `name`, `product_url`.
- `catalog_offer` có `offer_id`, `product_key`, listing, retailer, giá, tồn kho và availability.
- `catalog_attribute` chứa thuộc tính đã parse từ catalog specification.

Tham chiếu: [airflow/dags/gold_sync/pg_schema.sql](../../airflow/dags/gold_sync/pg_schema.sql#L7-L57), [airflow/dags/gold_sync/sync.py](../../airflow/dags/gold_sync/sync.py#L92-L109).

Vì vậy input đúng cho đợt này là một **product snapshot** từ `catalog_product` (hoặc Gold export tương đương), không phải danh sách offer. Không dùng `offer_id`, giá, tồn kho hay retailer để quyết định tài liệu thuộc sản phẩm nào.

### 2.2 Runtime crawler có thể tái sử dụng một phần

Crawler hiện tại đã có các thành phần hữu ích:

- HTTP/browser transport, timeout/retry;
- resource guard và host lock;
- streaming output, flush/fsync;
- batch output, marker `_SUCCESS`, manifest và hash;
- raw evidence để parse/replay offline.

Tham chiếu: [crawlers/common/writer.py](../../crawlers/common/writer.py#L1-L12), [crawlers/common/writer.py](../../crawlers/common/writer.py#L16-L95), [airflow/dags/crawler_orchestration.py](../../airflow/dags/crawler_orchestration.py#L83-L156).

Tuy nhiên, writer hiện tại bắt buộc đúng schema 22 trường marketplace ([crawlers/common/writer.py](../../crawlers/common/writer.py#L48-L57)). Schema này không đủ cho document RAG vì thiếu title, text, source, license, mapping tier, content hash, page/section và trạng thái quarantine. Do đó cần writer/manifest contract riêng.

### 2.3 Serving AI hiện chưa có document ingestion hoàn chỉnh

Repo đã có hướng đồng bộ catalog vào Postgres/AI, nhưng `gold_sync` hiện xây các bảng catalog product/offer/attribute; không có bảng document/chunk, provenance hoặc trạng thái mapping. Parser hiện tại là parser thuộc tính catalog, fail-closed, không phải parser tài liệu dài ([airflow/dags/gold_sync/parser.py](../../airflow/dags/gold_sync/parser.py#L1-L16)).

Vì vậy guide đúng khi tách RAG khỏi catalog. Việc ingest tài liệu phải là một bounded pipeline mới, không chen vào luồng Gold → catalog hiện hữu.

## 3. Điểm cần chỉnh trong guide trước khi triển khai

Guide nhìn chung phù hợp với yêu cầu mới, nhưng cần chốt các điểm sau:

1. **Phạm vi phải ghi rõ one-shot.** Không tạo lịch refresh. Các trường `fetched_at` và `batch_id` vẫn cần để audit; `source_published_at` là optional.
2. **Input phải là product snapshot.** Snapshot cần có `product_key`, `brand`, `name/model`, `category_code`, `product_url`, `is_active` và nguồn snapshot. Offer chỉ là dữ liệu tham khảo, không phải crawl unit.
3. **Không yêu cầu 100% coverage.** Nghiệm thu theo document đã thu được và trạng thái từng product: `matched`, `unverified`, `conflict`, `no_evidence`, `blocked_or_not_allowed`, `fetch_failed`. Product không có document hợp lệ không làm batch fail toàn bộ.
4. **Tách `mapping_status` khỏi `crawl_status`.** `mapping_status` nói document có gắn đúng product không; `crawl_status` nói fetch/parse thành công hay không.
5. **Bổ sung `batch_id`, `product_snapshot_id`, `retrieval_status`, `supersedes_document_id`** vào metadata. `retrieval_status=active` chỉ dành cho document đã matched, license được duyệt và kiểm tra nội dung đạt.
6. **Chốt full document hay chunk.** Đề xuất batch bàn giao full normalized document trước; chunking là bước ingest deterministic sau đó để dễ kiểm tra hash và lineage.
7. **Chốt chính sách review.** Review là claim của source; không ghi vào `catalog_attribute` và không biến thành hard fact.
8. **License/robots là gate trước crawl**, không phải chỉ là checklist sau crawl. Source không được duyệt thì không fetch.
9. **Nên thêm SSRF/safety gate cho URL.** Chỉ cho phép `http/https`, chặn localhost/private IP/redirect ra host không được phép, giới hạn content size và loại bỏ credential/cookie khỏi output.
10. **Mẫu JSON có `title` lặp hai lần.** Cần sửa thành một field duy nhất.

## 4. Phương án triển khai đề xuất

### Giai đoạn A — Chuẩn bị và đóng băng phạm vi

1. Chốt danh sách domain được phép và loại tài liệu được phép lưu/trích dẫn.
2. Đọc một lần từ serving DB để tạo `product_snapshot.jsonl` hoặc Parquet gồm:
   `product_key`, `brand`, `name`, `category_code`, `product_url`, `is_active`, `source_snapshot_id`.
3. Gán `batch_id` bất biến cho lần crawl.
4. Chọn một hoặc hai category trước; không lấy toàn bộ danh mục nếu chưa cần.
5. Không đụng vào dữ liệu Bronze/Silver/Gold/catalog cũ.

### Giai đoạn B — Discovery theo sản phẩm

Với mỗi product trong snapshot:

1. Ưu tiên link support/manual/spec từ `product_url` hoặc trang hãng có liên kết rõ.
2. Chỉ tìm thêm bằng brand + model token sau khi đã loại token chung.
3. Ghi từng candidate vào `document_candidates.jsonl`, bao gồm URL, source, document type, discovery method và lý do.
4. Không dùng LLM để tự quyết định mapping. Candidate không chắc chắn chuyển `quarantine`/`unverified`.

Đơn vị retry là `(product_key, candidate_url)`. Một product có thể có zero hoặc nhiều document; một document không được gộp nhiều product nếu không có mapping từng phần.

### Giai đoạn C — Fetch và normalize

1. Fetch URL qua transport độc lập; lưu raw response chỉ khi license cho phép.
2. Hỗ trợ HTML và PDF trước; review HTML để sau nếu license/source đã duyệt.
3. Chuẩn hóa text deterministic, không tóm tắt bằng LLM.
4. Giữ heading, bảng, phủ định, cảnh báo, đơn vị, điều kiện đo và page/section/offset.
5. Tính `content_hash = SHA-256(normalized_text)`.
6. Xác định `document_id` ổn định theo source + canonical URL + loại tài liệu; không dùng URL tạm hoặc timestamp làm identity duy nhất.

### Giai đoạn D — Validate và quarantine

Validate tối thiểu:

- URL là HTTP(S), source/domain đã allowlist;
- có license note đã duyệt;
- text không rỗng và không vượt giới hạn kích thước;
- hash khớp text bàn giao;
- product_key tồn tại trong product snapshot;
- mapping tier hợp lệ;
- duplicate URL/document ID/content hash được phát hiện;
- không chứa secret, cookie, token hoặc dữ liệu login;
- document conflict/unverified không được active retrieval.

Các lỗi của một product chỉ làm product đó `failed`/`no_evidence`; không làm mất toàn bộ những product khác đã thành công. Batch chỉ fail ở lỗi contract/toàn vẹn manifest hoặc lỗi hạ tầng nghiêm trọng.

### Giai đoạn E — Ingest document store

Tạo namespace/tables riêng, tối thiểu:

```text
rag_document(
  document_id primary key,
  product_key,
  document_type,
  title,
  language,
  source_url,
  source_name,
  license_note,
  fetched_at,
  content_hash,
  mapping_tier,
  mapping_status,
  crawl_status,
  retrieval_status,
  is_mock,
  batch_id,
  product_snapshot_id,
  normalized_text,
  metadata_json
)

rag_chunk(
  chunk_id primary key,
  document_id references rag_document,
  product_key,
  text,
  char_start,
  char_end,
  content_hash,
  chunker_version,
  embedding_status,
  metadata_json
)
```

Có thể dùng Postgres hiện tại nếu muốn, nhưng phải tạo bảng/schema riêng và không cho job document ghi vào các bảng catalog/offer/attribute. Nếu document store hoặc vector index chưa sẵn sàng, dừng ở validated JSONL + manifest là phương án an toàn hơn việc ingest dở dang.

## 5. Output contract đề xuất

Folder runtime nên tách khỏi `data/processed/<source>/` của marketplace:

```text
data/rag_document_crawl/
  batch=<batch_id>/
    product_snapshot.jsonl
    document_candidates.jsonl
    documents.jsonl
    chunks.jsonl                 # optional ở batch crawl; có thể tạo lúc ingest
    quarantine.jsonl
    manifest.json
    report.json
    _SUCCESS
```

Một document active nên có tối thiểu:

```json
{
  "document_id": "vendor-model123-manual",
  "product_key": "product-key-from-serving-db",
  "document_type": "user_manual",
  "title": "User Manual - Model 123",
  "language": "vi",
  "source_url": "https://example.com/manual.pdf",
  "source_name": "Vendor Support",
  "license_note": "Approved by DE ...",
  "fetched_at": "2026-11-27T08:00:00Z",
  "content_hash": "sha256-of-normalized-text",
  "mapping_tier": "source_url",
  "mapping_status": "matched",
  "crawl_status": "fetched",
  "retrieval_status": "active",
  "batch_id": "rag-once-20261127",
  "product_snapshot_id": "gold-snapshot-or-serving-export",
  "is_mock": false,
  "content_format": "pdf_text",
  "text": "..."
}
```

## 6. Orchestration và vận hành

Đề xuất entry point là CLI độc lập, ví dụ:

```text
python -m rag_document_crawl.run \
  --product-snapshot data/rag_document_crawl/batch=.../product_snapshot.jsonl \
  --source-policy config/rag_sources.yaml \
  --batch-id rag-once-YYYYMMDD \
  --output-root data/rag_document_crawl
```

Không thêm cron/schedule và không bật DAG daily. Nếu cần Airflow vì môi trường runtime, tạo DAG manual-only hoặc task chạy một lần với schedule bị tắt; không dùng DAG `crawler_batch` vì DAG đó được thiết kế cho category/marketplace và schema 22 trường. Cơ chế retry phải reuse raw/candidate của cùng batch, không tạo batch mới vô tình và không append vào batch đã `_SUCCESS`.

Có thể tái sử dụng các guard/host lock/HTTP utility hiện có, nhưng phải có allowlist host riêng cho document source và quota theo host. Không bypass robots, paywall, login, anti-bot hoặc điều khoản sử dụng.

## 7. Tiêu chí nghiệm thu cho lần crawl này

### Phải đạt

- Catalog/offer cũ không bị sửa hoặc xóa.
- Input chỉ gồm product snapshot; không crawl theo offer.
- Batch có manifest/reconciliation và trạng thái từng product/document.
- 100% document active có source URL, license note, hash, timestamp và product_key hợp lệ.
- Không có orphan/mapping conflict trong active retrieval.
- Candidate chưa chắc chắn nằm ngoài retrieval.
- Có provenance trong kết quả retrieval: `document_id`, source URL, product_key và đoạn/page nếu có.
- Chạy lại cùng batch không tạo duplicate hoặc overwrite bất ngờ.
- Không có secret/cookie/token trong output.

### Không bắt buộc

- Không cần mọi product đều có manual/spec/review.
- Không cần crawl toàn bộ category.
- Không cần đưa document vào Silver/Gold.
- Không cần lịch refresh sau lần chạy này.
- Không cần tạo lại catalog product hoặc offer.

## 8. Rủi ro và cách giảm thiểu

| Rủi ro | Cách giảm thiểu |
|---|---|
| Gắn nhầm manual vào model gần giống | mapping tier, deterministic token match, quarantine và DE review |
| Source không cho lưu/trích dẫn toàn văn | source policy gate; chỉ metadata/excerpt nếu được duyệt |
| Website chặn hoặc thay đổi layout | giữ candidate/raw hợp lệ, status per product, không coi thiếu tài liệu là catalog failure |
| PDF scan không có text | đánh dấu `parse_failed`; không OCR tự động nếu chưa có policy chất lượng |
| Document lỗi chứa prompt injection | coi text là dữ liệu không tin cậy; lọc/đánh dấu và không cho text điều khiển pipeline |
| Chunk sai product | chunk kế thừa `document_id` và `product_key`; validate FK trước indexing |
| Dữ liệu cũ bị ảnh hưởng | namespace/output/database schema riêng; job chỉ có quyền insert vào document tables |
| One-shot nhưng bị chạy lại | batch ID bất biến, manifest `_SUCCESS`, idempotency theo document ID + content hash |

## 9. Kết luận triển khai

Lần crawl bổ sung **có tính khả thi cao ở mức kiến trúc**, vì serving DB đã có `product_key`, category, brand/name và product URL; crawler runtime cũng có các primitive về fetch, resource guard, retry và manifest. Tuy nhiên, đây **không phải một category crawl bổ sung** của pipeline marketplace hiện tại. Cần coi nó là một bounded document-ingestion pipeline mới.

Phương án an toàn nhất:

1. export product snapshot một lần từ serving DB;
2. duyệt source/license;
3. discovery và crawl theo `product_key`;
4. lưu full normalized documents + quarantine + manifest;
5. validate/reconcile;
6. ingest vào document store/index riêng;
7. không chạm dữ liệu catalog/offer cũ và không tạo lịch.

Guide hiện tại đủ tốt làm policy nền, nhưng cần bổ sung `crawl_status`, one-shot `batch_id`, product snapshot lineage, trạng thái `no_evidence`, và ràng buộc schema/namespace riêng trước khi bắt đầu viết code.
