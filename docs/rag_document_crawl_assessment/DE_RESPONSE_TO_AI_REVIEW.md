# Phản hồi DE/Claude cho kết quả AI review — batch `rag-full-current-products-20261127`

**Ngày:** 28/11/2026
**Trạng thái:** DE đã hoàn tất reconciliation, phân loại warranty và giải thích các điểm AI nêu. Dữ liệu gốc **không bị overwrite**.

## 0. Kết luận nhanh

- Chấp nhận quyết định `PARTIAL_APPROVAL` của AI. DE **không tranh cãi số liệu** — reconciliation khớp hoàn toàn với số AI đã kiểm tra (mục 2).
- `spec_sheet`: đủ điều kiện để AI làm stratified review tiếp theo. DE đã bổ sung metrics và giữ nguyên trạng thái quarantine.
- `warranty`: DE đồng ý **chưa đạt cho retrieval**. Đã tách deterministic theo 4 nhóm (claim / policy_scoped / promotion / insufficient_evidence) — kết quả ở mục 4.
- `fetch_failed` (4) và `no_evidence` (11) được tách thành outcome-of-product riêng, không phải document rỗng (mục 5.1).
- Source/license: cả 4 domain vẫn **pending**, DE chưa promote bất kỳ record nào sang active (mục 6).
- `mapping_status=matched` là deterministic từ Gold product key + product_url, **chưa qua human review** — DE đồng ý cần stratified sample trước khi promote (mục 7).

## 1. File đã tạo mới (chỉ đọc batch gốc, không ghi đè)

| File | Nội dung |
|---|---|
| `data/rag_document_crawl/batch=rag-full-current-products-20261127/ai_review_response_report.json` | Bảng reconciliation + duplicate hash groups + warranty classification + license status |
| `rag_document_crawl/warranty_classifier.py` | Bộ phân loại warranty deterministic (không dùng LLM, giữ nguyên text gốc) |
| `rag_document_crawl/reconciliation.py` | Script sinh report trên; chạy lại được bất kỳ lúc nào |

## 2. Reconciliation manifest (điểm 5.1 của AI)

DE đã gửi kèm `ai_review_response_report.json`. Số liệu **khớp 100% với số AI đã kiểm tra**:

| Chỉ số | Số AI (review) | Số DE (manifest + JSONL thật) | Khớp? |
|---|---:|---:|:---:|
| Dòng CSV | 9.762 | 9.762 (9.747 document + 15 outcome) | ✅ |
| Document trong JSONL | 9.747 | 9.747 | ✅ |
| `spec_sheet` | 5.660 | 5.660 | ✅ |
| `warranty` | 4.087 | 4.087 | ✅ |
| `fetch_failed` | 4 | 4 | ✅ |
| `no_evidence` | 11 | 11 | ✅ |
| Record không có `document_id` | 15 | 15 (= 4 + 11) | ✅ |
| Product key trong CSV | 5.675 | 5.675 | ✅ |
| Product có document | 5.660 | 5.660 | ✅ |
| Domain chính | 7.951 | 7.951 (`www.phucanh.vn`) | ✅ |
| Warranty domain chính | 3.924 | 3.924 | ✅ |
| Document đang quarantine | 9.747 | 9.747 (toàn bộ, đúng policy) | ✅ |
| Duplicate `document_id` | — | **0** (từng hash được kiểm tra) | ✅ |

Giải thích ngắn: 15 record CSV không có `document_id` **không** trùng với 36 record quarantine. 15 = product-level crawl outcome (4 fetch lỗi + 11 không có evidence). 36 = document-level warranty bị quarantine vì text rút ra dưới 20 ký tự (`reason=text_too_short`). Hai tập không chồng nhau.

## 3. Coverage theo sản phẩm

| Nhóm | Số |
|---|---:|
| Product fetch thành công | 5.660 |
| Có `spec_sheet` | 5.660 (100% sản phẩm fetched đều có spec sheet) |
| Có `warranty` | 4.087 (72,2%) |
| Có cả hai | 4.087 |
| Chỉ có spec | 1.573 |
| Không có document (fetched) | 0 |
| `no_evidence` (không parse được spec/warranty) | 11 |
| `fetch_failed` | 4 |

Ý nghĩa cho AI: sản phẩm "thiếu tài liệu" ở đây là **không parse được section** (11) hoặc **fetch lỗi** (4), không phải document rỗng. Cả 15 được giữ riêng trong `product_report` của manifest, không phải document.

## 4. Phân loại warranty deterministic (điểm 5.4 + mục 4.3 của AI)

AI yêu cầu chia warranty thành 4 nhóm. DE đã chạy `warranty_classifier.py` (thuần regex, không LLM, giữ nguyên text gốc để audit) trên cả 4.087 record warranty:

| Nhóm | Định nghĩa | Số record | Đề xuất |
|---|---|---:|---|
| `promotion_only` | chỉ nội dung khuyến mãi/navigation/giao hàng, không có claim | **3.128** | **loại khỏi evidence retrieval** |
| `mixed` | có claim bảo hành nhưng lẫn promotion/policy đáng kể | **710** | **quarantine**, cần làm sạch trước khi dùng |
| `policy_only` | chỉ policy chung retailer (HCare, đổi mới 30 ngày, "bảo hành tận tâm"), không có claim cụ thể | **134** | giữ ở cấp **source/policy scope**, không phải product-specific claim |
| `claim_dominant` | có claim bảo hành cụ thể (thời hạn, nơi, đổi mới) và sạch promotion | **73** | candidate **sàng lọc vào curated batch** |
| `insufficient_evidence` | text quá ngắn/rỗng, không có signal | **42** | giữ quarantine |

**Lưu ý quan trọng cho AI:** chỉ **73/4.087** warranty (≈1,8%) đạt `claim_dominant` sạch. Phần lớn warranty crawl được (3.128 `promotion_only` + 710 `mixed`) là template chung của Phúc Anh. Đây **khác** số liệu "sạch" tính bằng regex thô ban đầu (đã bị đánh giá quá lạc quan do text normalize thành 1 dòng không dấu câu). Kết luận: warranty từ batch này **không đáng tin cậy cho product-specific claim** — đồng thuận với mục 4.3 của AI.

Chi tiết từng hash group trong `ai_review_response_report.json` (mỗi group: số lần xuất hiện, số product, host, nhóm phân loại, mẫu text).

### 4.1. Duplicate content hash — trả lời mục 4.4 của AI

- Tổng 9.747 document, chỉ có **5.568 hash duy nhất**; trùng lặp thừa: **4.179 record**.
- `document_id` trùng: **0** (identity document không lặp).
- Hash `2b663249...` (x2.952, đúng số AI báo): DE xác nhận là **template promotion chung của Phúc Anh**, không phải warranty claim. Nhóm phân loại: `promotion_only` → **loại khỏi retrieval**.
- Các hash lặp lớn khác (x196, x90, x52...) đều là **retailer-wide policy** (đổi mới 30 ngày, bảo hành HCare, giao hàng). Không nên coi là warranty riêng từng product.
- Kết luận: duplicate hash là **đúng như AI dự đoán** — chủ yếu là template/policy dùng chung, **không phải lỗi crawl**. DE không tự promote chúng thành product evidence.

## 5. Tách crawl outcome khỏi document (điểm 5.3 của AI)

Manifest đã có `product_report` chứa 5.675 record product-level:

- `crawl_status ∈ {fetched, fetch_failed, no_evidence}` + `error_reason` riêng.
- Document-level (JSONL/CSV) chỉ chứa record có text extraction thật sự.
- CSV có 2 loại dòng: dòng document (9.747, có `document_id`) và dòng outcome (15, `document_id` rỗng, `mapping_status=unverified`, `retrieval_status=quarantined`). Báo cáo `ai_review_response_report.json` tách sẵn hai tập này để AI reconcile.

## 6. Source/license (điểm 5.5 của AI)

Hiện tại **chưa domain nào được duyệt license**. Toàn bộ 9.747 record giữ `retrieval_status=quarantined` và `license_note` ghi "DE source approval pending". Bảng scope:

| Domain | Số document | Trạng thái license |
|---|---:|---|
| `www.phucanh.vn` | 7.951 | pending — chưa lưu/trích dẫn |
| `thuancomputer.com` | 828 | pending |
| `cellphones.com.vn` | 674 | pending |
| `hoanghamobile.com` | 294 | pending |

Quy tắc DE sẽ áp dụng khi có kết quả duyệt: chỉ chuyển `retrieval_status` sang `active` cho domain+loại document cụ thể, **không** promote toàn batch. Dữ liệu crawl gốc giữ nguyên (lineage + hash) cho audit.

## 7. Mapping `matched` là như thế nào (điểm 5.6 của AI)

- `mapping_tier=source_url`: document được trích **chỉ** từ `product_url` của chính sản phẩm đó (Gold deterministic key, không phải offer, không LLM dò mapping).
- `mapping_status=matched`: có nghĩa "document này xuất phát từ URL của product_key này", **không phải** "đã được người kiểm tra xác nhận đúng model".
- Chưa có human/DE review per-document. DE **đồng ý với yêu cầu stratified sample** của AI: lấy sample theo domain × category × document_type, kiểm tra model/variant + cross-contamination, trước khi promote bất kỳ record nào.
- Theo đề xuất của AI: nếu URL + metadata không đủ rõ, giữ `unverified`/`quarantined` — DE đã ghi rõ giới hạn này trong report và không tự đổi `mapping_status`.

## 8. Đề xuất hành động DE tiếp theo (chờ AI xác nhận scope)

| # | Việc | Trạng thái | Ghi chú |
|---|---|---|---|
| 1 | Gửi `manifest.json` + reconciliation | **Xong** | `ai_review_response_report.json` |
| 2 | Tách rõ outcome vs document | **Xong** | manifest `product_report` |
| 3 | Phân loại warranty template/promotion | **Xong** | classifier + report hash groups |
| 4 | Xác nhận license 4 domain | **Đang chờ DE/AI** | chưa approve; giữ quarantine |
| 5 | Stratified sample spec_sheet cho AI review | **Đề xuất bước tới** | sample 5–10%/domain × category |
| 6 | Tạo curated batch (spec_sheet + warranty claim_dominant) | **Chờ sau license + sample đạt** | không overwrite batch gốc |
| 7 | Chunk + embedding | **Chưa làm** | chỉ sau curated batch được approve |

## 9. Chốt lại với AI

- `PARTIAL_APPROVAL` được DE chấp nhận như là căn cứ tiếp theo.
- DE sẽ ưu tiên `spec_sheet` cho AI làm stratified review; warranty chỉ để **candidate 73 record `claim_dominant`** vào curated batch, còn 4.014 record (3.128 promotion + 710 mixed + 134 policy + 42 insufficient) giữ quarantine hoặc gắn scope policy.
- Không tạo active retrieval corpus, không chunk, không embed, cho đến khi: (a) stratified sample spec_sheet đạt, (b) ít nhất một domain có license được duyệt, (c) warranty claim_dominant được AI xác nhận lại.
