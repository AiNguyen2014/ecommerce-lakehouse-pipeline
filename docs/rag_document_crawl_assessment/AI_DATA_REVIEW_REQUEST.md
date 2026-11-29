# Yêu cầu team AI review và duyệt dữ liệu RAG document crawl

**Batch cần review:** `rag-full-current-products-20261127`  
**Mục tiêu:** kiểm tra chất lượng extraction, product mapping, provenance và khả năng dùng cho bước chunking/embedding trước khi đưa vào production retrieval.

## 1. File bàn giao

Team AI vui lòng review hai file sau:

1. [documents_review.csv](../../data/rag_document_crawl/batch=rag-full-current-products-20261127/documents_review.csv)
   - Bảng review chính.
   - Mỗi dòng tương ứng với một document đã crawl.
   - Có `text_preview`, không phải toàn bộ full text.
   - Dùng để kiểm tra nhanh product identity, loại document, source và nội dung trích xuất.

2. [manifest.json](../../data/rag_document_crawl/batch=rag-full-current-products-20261127/manifest.json)
   - Thống kê toàn batch.
   - Có trạng thái từng product, số document, lỗi fetch và record quarantine.
   - Dùng để đối chiếu coverage và reconciliation.

Batch đầy đủ hiện có:

- 5.675 product input;
- 5.661 product fetch thành công;
- 4 product fetch lỗi;
- 10 product không tìm thấy evidence spec/warranty;
- 9.749 document đã trích xuất;
- 36 record quarantine.

## 2. Phạm vi review

Review theo bốn nhóm chính:

1. **Product mapping:** document có gắn đúng sản phẩm không?
2. **Document classification:** `spec_sheet` và `warranty` có được gán đúng không?
3. **Content quality:** text có đủ sạch, đủ đầy và không làm sai nghĩa nguồn không?
4. **Retrieval readiness:** dữ liệu đã đủ điều kiện để chunking/embedding hay còn cần xử lý?

Không review giá bán, tồn kho hoặc offer. Đơn vị identity của document là `product_key`, không phải `offer_id`.

## 3. Các trường cần kiểm tra trong CSV

Team AI vui lòng kiểm tra tối thiểu các field sau:

| Field | Câu hỏi cần trả lời |
|---|---|
| `document_id` | Có ổn định và không bị duplicate bất thường không? |
| `product_key` | Có map đúng về product không? Có orphan/missing key không? |
| `category_code` | Category có phù hợp với product name không? |
| `brand` | Brand trong metadata có khớp với tên sản phẩm không? |
| `product_name` | Có đúng model/variant được mô tả trong text không? |
| `document_type` | `spec_sheet` hay `warranty` có đúng loại không? |
| `title` | Có phản ánh đúng product/document không? |
| `source_url` | Có phải URL nguồn cụ thể của sản phẩm không? |
| `source_name` | Domain/source có xác định được không? |
| `language` | Có phù hợp với nội dung không? |
| `mapping_tier` | `source_url` có phải mapping tier hợp lý không? |
| `mapping_status` | `matched` có đáng tin cậy không? |
| `crawl_status` | Trạng thái fetch/parse có đúng không? |
| `retrieval_status` | Có nên giữ quarantine hay chuyển active sau khi được duyệt? |
| `content_hash` | Có thể dùng cho dedup và lineage không? |
| `text_length` | Text có quá ngắn, quá dài hoặc bất thường không? |
| `text_preview` | Nội dung có đúng, sạch và hữu ích cho AI không? |

## 4. Checklist review `spec_sheet`

### 4.1. Nội dung phải đạt

- CPU/model CPU được giữ đúng như nguồn;
- RAM, loại RAM, bus RAM và dung lượng không bị mất;
- storage giữ đúng dung lượng, loại ổ và giao thức;
- GPU/card đồ họa không bị nhầm với CPU hoặc card tích hợp;
- màn hình giữ đúng kích thước, độ phân giải, tần số quét và loại panel nếu nguồn có;
- pin, cổng kết nối và hệ điều hành được giữ nếu có;
- đơn vị đo và số thập phân không bị đổi;
- các phủ định/giới hạn như `không hỗ trợ`, `không tích hợp`, `onboard`, `NoOS` vẫn còn nguyên;
- không xuất hiện nội dung của sản phẩm khác;
- không tự suy diễn field mà source không công bố.

### 4.2. Lỗi cần đánh dấu

Đánh dấu nếu gặp một trong các trường hợp:

- model trong `product_name` khác model được mô tả;
- thông số bị gộp làm mất ranh giới giữa label và value;
- nội dung bị cắt giữa câu hoặc mất đơn vị;
- dữ liệu quảng cáo bị đưa vào spec như một fact kỹ thuật;
- duplicate cùng một specification nhưng khác `document_id` không có lý do;
- text chứa menu, footer, breadcrumb hoặc nội dung unrelated;
- thông số mâu thuẫn rõ ràng với product title;
- text quá ngắn để dùng cho retrieval.

## 5. Checklist review `warranty`

Warranty cần review nghiêm ngặt hơn vì batch hiện tại có thể lẫn nội dung retailer không thuộc chính sách bảo hành.

### 5.1. Nên giữ

- thời hạn bảo hành;
- nơi/đơn vị bảo hành;
- phạm vi bảo hành;
- điều kiện bảo hành;
- bảo hành toàn cầu/chính hãng;
- chính sách đổi mới nếu được trình bày rõ cùng chính sách bảo hành.

### 5.2. Nên đánh dấu là nhiễu

- giao hàng;
- trả góp;
- khuyến mãi;
- banner bán hàng;
- lời giới thiệu retailer;
- dịch vụ kỹ thuật chung không liên quan tới sản phẩm;
- CTA, menu, breadcrumb hoặc link điều hướng.

### 5.3. Quy tắc quyết định

- Nếu phần warranty có thể tách sạch: đánh dấu `cleanable`.
- Nếu nội dung warranty và promotional text không thể tách đáng tin cậy: đánh dấu `quarantine`.
- Nếu chỉ còn nội dung chung, không có claim warranty cụ thể: đánh dấu `insufficient_evidence`.
- Không tự biến nội dung thiếu bằng suy luận từ thời hạn ghi trong product name.

## 6. Kiểm tra coverage và reconciliation

Từ `manifest.json`, team AI vui lòng xác nhận:

- tổng product input có đúng 5.675 không;
- có đúng 5.661 product fetch thành công không;
- 4 `fetch_failed` có được liệt kê đầy đủ không;
- 10 `no_evidence` có được phân biệt với fetch failure không;
- 9.749 document có hợp lý so với product coverage không;
- 36 record quarantine có lý do cụ thể không;
- mọi active candidate có `product_key`, `source_url`, `content_hash` và timestamp;
- không có orphan document không map được về product input;
- không có product bị gắn nhầm nhiều model/variant.

Nếu số liệu trong CSV và manifest không khớp, đánh dấu **reject pending reconciliation**.

## 7. Tiêu chí duyệt

### Có thể duyệt để sang bước curated/chunking

Chỉ approve nếu tất cả điều kiện sau đạt:

- mapping theo `product_key` được xác nhận;
- không có orphan hoặc cross-product contamination;
- `spec_sheet` không có lỗi nghiêm trọng về số liệu/model;
- các phủ định, đơn vị và giới hạn kỹ thuật được bảo toàn;
- warranty đã được tách sạch hoặc được đánh dấu quarantine;
- provenance đủ gồm `document_id`, `product_key`, `source_url`, `content_hash`;
- coverage và manifest đã reconcile;
- source/license được xác nhận hoặc dữ liệu vẫn bị giới hạn ở review, chưa active retrieval.

### Chưa được approve production retrieval nếu

- mapping chưa được kiểm tra;
- warranty còn lẫn quảng cáo đáng kể;
- source/license chưa được duyệt;
- chưa có chunk metadata và provenance;
- còn duplicate hoặc conflict chưa giải quyết;
- text có nguy cơ prompt injection/chỉ dẫn không liên quan làm ảnh hưởng pipeline;
- chưa có retrieval evaluation trên tập câu hỏi mẫu.

## 8. Quyết định cần gửi lại

Team AI vui lòng trả lời theo một trong các mức sau:

### `APPROVE_FOR_CURATED`

Dữ liệu đủ tốt để tạo curated batch, làm sạch warranty và chuẩn bị chunking. Chưa đồng nghĩa với production retrieval approval.

### `APPROVE_FOR_CHUNKING`

Có thể tiến hành deterministic chunking trên các document đã đạt; ghi rõ loại document/domain được approve.

### `REJECT_PENDING_FIXES`

Chưa đạt. Vui lòng liệt kê lỗi, field, `document_id`, `product_key` và nhóm nguyên nhân.

### `PARTIAL_APPROVAL`

Chỉ approve một phần, ví dụ:

- approve `spec_sheet`, reject `warranty`;
- approve một số domain;
- approve một số category;
- approve một số mapping tier.

## 9. Format phản hồi đề nghị

Team AI có thể phản hồi theo mẫu sau:

```text
Decision: APPROVE_FOR_CURATED | APPROVE_FOR_CHUNKING | REJECT_PENDING_FIXES | PARTIAL_APPROVAL

Reviewed batch: rag-full-current-products-20261127
Reviewed files:
- documents_review.csv
- manifest.json

Coverage assessment:
- Product mapping: PASS / FAIL / PARTIAL
- Spec sheet quality: PASS / FAIL / PARTIAL
- Warranty quality: PASS / FAIL / PARTIAL
- Provenance: PASS / FAIL / PARTIAL
- Manifest reconciliation: PASS / FAIL
- Source/license: APPROVED / PENDING / REJECTED

Approved scope:
- Domains:
- Categories:
- Document types:

Blocking issues:
1. document_id / product_key / field / issue / severity
2. ...

Recommended next actions:
1. ...
2. ...
```

## 10. Trạng thái dữ liệu hiện tại

Dữ liệu batch hiện được dùng cho **quality review và mapping review**. Không tạo embedding hoặc đưa thẳng vào production retrieval trước khi team AI hoàn tất đánh giá và source/license được phê duyệt.

Pipeline dự kiến sau khi được approve:

```text
documents_review.csv + manifest.json
    -> AI review
    -> curated document batch
    -> warranty cleaning / validation
    -> deterministic chunking
    -> embedding
    -> vector/document store
    -> retrieval evaluation
```
