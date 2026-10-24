# Silver Design Review — Electronics

Ngày: **23/10/2026, Asia/Bangkok**. Trạng thái: **ĐỀ XUẤT CHỜ PHÊ DUYỆT**.

Phạm vi lần này là phân tích và thiết kế. Không triển khai transformation, tạo bảng Iceberg, chạy Docker, thay đổi crawler/DAG, Bronze hoặc Ubuntu VM. Các tên bảng dưới đây là tên logic đề xuất.

## A. Bronze Assessment

### A1. Bằng chứng và giới hạn

Đối chiếu ba lớp bằng chứng, không cộng gộp các snapshot:

1. [EDA ngày 20/10](../../eda/reports/chatgpt_handoff_2026-10-20/summary_metrics.json): kiểm tra 59.100 dòng, profile mẫu 17.789 quan sát/116 file. Đây là nguồn số liệu identity và nested paths; không phải full EDA.
2. [Kiểm kê final ngày 22/10](../../eda/reports/data_inventory_20261022/final/summary.json): 126 file `validated_local`, 59.991 quan sát, 45/72 unit có dữ liệu hợp lệ. Có thêm 891 quan sát Thuận Computer so với EDA cũ.
3. Lần review này đọc lại **toàn bộ 126 file**, parse numeric JSON bằng Decimal và kiểm tra SHA256/số dòng với kiểm kê final: **59.991 dòng, 126/126 hash khớp**. Kết quả ở [analysis_evidence.json](analysis_evidence.json), tái tạo bằng [profile_inputs.py](profile_inputs.py). Script chỉ đọc danh sách input đóng băng và ghi báo cáo cạnh script; không phải pipeline Silver.

| Nguồn | Unit hợp lệ / cấu hình | File hợp lệ | Quan sát đọc đầy đủ | Nhận xét |
|---|---:|---:|---:|---|
| CellphoneS | 8/12 | 22 | 2.469 | ID có cả number/string/null; specs chứa cả metadata lẫn kỹ thuật |
| FPT Shop | 7/13 | 17 | 444 | Rating >5 ở cả 444 dòng; specs có nhiều footer/UI |
| Hoàng Hà Mobile | 6/8 | 18 | 3.215 | Có specs hữu ích, nhưng thiếu specs và tồn kho đáng kể |
| Phong Vũ | 11/11 | 34 | 50.506 | Specs chỉ có `parent_product_id`; category chồng lấn/hỗn hợp |
| Phúc Anh | 0/14 | 0 | 0 | Chưa có input validated trong snapshot, không kết luận không có dữ liệu ngoài snapshot |
| Thuận Computer | 13/14 | 35 | 3.357 | Có thông số linh kiện; thiếu brand và price đáng kể |
| **Tổng** | **45/72** | **126** | **59.991** | **Quan sát, không phải số sản phẩm duy nhất** |

Các file/crawl phát sinh sau kiểm kê 22/10 chưa thuộc denominator này. Không chờ Phúc Anh hoàn tất để thiết kế/pilot nguồn khác; batch mới phải qua cùng cổng xác thực rồi profile bổ sung. eBay có code crawler nhưng ngoài denominator 72 unit và chưa có dữ liệu validated được phân tích; hỗ trợ eBay là bước mở rộng phải kiểm chứng riêng.

`validated_local` chứng minh crawler output local, **không chứng minh Bronze remote đã commit**. EDA cũ chưa có endpoint/credentials để xác minh Ozone. Review này không truy cập remote; cần giữ riêng trạng thái crawler success, transfer committed và remote bytes verified. Không suy ra bucket rỗng từ việc chưa xác minh.

Kiểm kê cũ còn 99 partial, 6 finalized chưa validated, một partial liên quan sự cố. Không đưa vào input Silver. Bản tái dựng 573 record Phúc Anh thiếu `crawler_at` gốc không phải dữ liệu đã phục hồi nguyên trạng; xem [biên bản sự cố](../../eda/INCIDENT_2026-10-20.md).

### A2. Kết quả quan trọng từ dữ liệu

Số liệu sau là full profile 59.991 dòng, khác mẫu EDA cũ:

| Chỉ tiêu | Bằng chứng | Hệ quả thiết kế |
|---|---|---|
| `item_id` hỗn hợp | CellphoneS: 2.284 number, 162 string, 23 null; Hoàng Hà thêm 6 null | String ở Silver, giữ native type ở lineage; không cast qua float |
| Giá thiếu | Thuận 1.235/3.357; Hoàng Hà 3/3.215 | Giữ NULL; phân loại khả năng so sánh giá riêng |
| Giá bằng 0 | Phong Vũ 12.374; CellphoneS 369; Hoàng Hà 15 | Giữ 0 nguồn, cảnh báo; chưa đủ căn cứ gọi là miễn phí hoặc hết hàng |
| Brand thiếu | Thuận 2.461; CellphoneS 855; Hoàng Hà 27 | Không tự lấy từ tên sản phẩm |
| Tồn kho thiếu | FPT/Hoàng Hà/Thuận: toàn bộ dòng; Phong Vũ 7.838; CellphoneS 178 | Không chuyển NULL thành 0 hoặc suy ra in-stock từ giá |
| Rating FPT | 444/444 giá trị >5 | Chưa biết thang điểm/ý nghĩa; không chia 20 hoặc clamp về 5 |
| Giá bán > giá gốc | 34 dòng Hoàng Hà | Warning về ngữ nghĩa giá, không tự đổi chỗ hai trường |
| `buying_options` | Tất cả dòng là array, phần tử string; ví dụ `FIXED_PRICE` ở cả năm nguồn | `ARRAY<STRING>` đủ cho dữ liệu đã thấy |
| Specs Phong Vũ | 50.506 object chỉ có key `parent_product_id` | Độ đầy đủ object không phải độ đầy đủ CPU/RAM/storage |
| Specs FPT | Các key UI/footer xuất hiện ở cả 444 dòng | Không đưa footer thành recommendation features |

[missingness_by_unit_batch_field.csv](missingness_by_unit_batch_field.csv) có 2.772 dòng theo source, marketplace, source category, ngày, batch và field; phân biệt null, chuỗi trắng, container rỗng. Main/subcategory canonical chưa được duyệt, nên **chưa thể báo missingness theo canonical taxonomy như dữ kiện chính thức**. Sau duyệt mapping sẽ join lại; nhóm chưa phân loại phải có denominator riêng. Báo cáo này không phân tích missing field vì input được chọn theo contract validated; batch mới thiếu field vẫn phải được phát hiện tại admission.

EDA mẫu ngày 20/10 có 268 nhóm duplicate candidates trong batch, 271 nhóm nhiều category, 4.956 nhóm lặp qua ngày, 286 nhóm nhiều native ID chung URL. Đây là **ứng viên**, không phải số duplicate được phép xóa. Full profile lần này không thấy exact duplicate trong từng file theo sorted JSON gồm `crawler_at`; chưa đo lại toàn bộ collision candidates trên full corpus, không suy rộng các số mẫu.

Ví dụ RAM cũ ở laptop ASUS X1404VA: specs `8GB DDR5 onboard + 8GB DDR5 SO-DIMM`, description `RAM 16GB`. Regex bắt số đầu có thể tạo false positive. Cần parser nhận cấu trúc bộ nhớ hoặc manual review; không chọn 8GB làm dung lượng tổng.

## B. Taxonomy Design

### B1. Taxonomy hai cấp đề xuất v1

Giữ hai cấp; `category` chỉ chứa canonical subcategory. Tên canonical dùng snake_case tiếng Anh, thống nhất plural cho loại sản phẩm; giữ `ram`, `software`, `cooling` là danh từ không đếm được. Không dùng thương hiệu, khuyến mãi hoặc mục đích sử dụng làm product type.

| Main category | Canonical subcategory đề xuất |
|---|---|
| `computers` | `laptops`, `desktop_pcs`, `all_in_ones`, `mini_pcs`, `workstations` |
| `computer_components` | `cpus`, `gpus`, `ram`, `ssds`, `hdds`, `motherboards`, `psus`, `cases`, `cooling` |
| `displays` | `monitors`, `monitor_accessories` |
| `office_equipment` | `printers`, `scanners`, `projectors`, `office_peripherals` |
| `peripherals_accessories` | `keyboards`, `mice`, `webcams`, `docks`, `cables` |
| `network_storage` | `routers`, `switches`, `access_points`, `nas_devices`, `external_storage` |
| `mobile_tablets` | `smartphones`, `tablets`, `mobile_accessories` |
| `audio_video` | `headphones`, `speakers`, `microphones`, `cameras` |
| `other_electronics` | `smart_home_devices`, `gaming_devices`, `tvs`, `home_appliances`, `software` |

Đây là candidate dictionary cho duyệt, **chưa phải taxonomy chính thức hoặc đã có coverage**. Một số loại như NAS, scanner, mini PC chưa có bằng chứng phân loại sản phẩm trong review này. Chỉ kích hoạt rule khi có nhãn kiểm chứng. Camera giám sát/action camera tạm cùng `cameras`; nếu nhu cầu so sánh khác biệt, đề nghị duyệt tách `security_cameras`/`action_cameras` thay vì tạo cấp thứ ba. Software được giữ theo prompt và dữ liệu FPT; nếu chỉ muốn thiết bị vật lý cần quyết định phạm vi.

### B2. Mapping đủ 72 unit và nhóm cần review

[category_mapping_review.csv](category_mapping_review.csv) liệt kê **72/72 unit cấu hình**, observed rows trong snapshot và candidate/review status. Tất cả `approved=false`; không tự nhận mapping coverage 100% chỉ vì đã liệt kê đủ unit. File dùng registry lịch sử 20/10; trước implementation phải diff với registry runtime mới.

| Source category / nguồn | Phương án |
|---|---|
| `laptop`, `computer_monitors`/`monitor`, `tablet`, `cpus`, `motherboards`, `ram`, `power_supplies`, `computer_cases`, `cpu_coolers` | Direct candidates tương ứng; vẫn kiểm tra mẫu sản phẩm/contamination từng source |
| `recording_microphone`, `printers`, `software` | Direct candidates; kiểm tra bundle/phụ kiện/license |
| `mobile_devices` | Candidate smartphones nhưng kiểm tra điện thoại phổ thông/phụ kiện trước khi duyệt |
| `desktop_computers`, `pc`, `gaming_computers`, `office_computers` | Phân biệt desktop/AIO/mini/workstation; gaming/office là use case, không thêm category ngang hàng |
| Phong Vũ `apple`, `clearance_items` | Collection theo brand/giá; phân loại từng sản phẩm |
| Phong Vũ `accessories`/`accessories_` | Listing URL trùng trong EDA; giữ provenance cả hai, không xóa đơn vị/crawl |
| `components`, `computer_components`, `pc_components` | CPU/GPU/RAM/PSU hoặc phụ kiện; riêng Phong Vũ `pc_components` là URL phụ kiện PC, không mặc định là linh kiện |
| `audio_devices`, `accessories`, `gaming_devices`, `networking_devices`, `storage_devices` | Category hỗn hợp; rule theo bằng chứng product type/specs/URL cụ thể |
| Phúc Anh `office_equipment`, `mobile_devices_and_tablets`, `projectors`, `cameras`, `gaming_computers` | Chưa có validated input; chỉ ghi candidate, kiểm tra phụ kiện/trình chiếu/gaming gear khi dữ liệu tới |

Rule precedence: product override đã duyệt → rule sản phẩm theo source/category + evidence → direct mapping đã duyệt. Nếu nhiều rule đồng thời trả kết quả khác nhau: `mapping_conflict`, chuyển review. Nếu chưa đủ bằng chứng: `category=NULL`, giữ record và lý do; **không đẩy sang Other Electronics** như thùng chứa unknown.

Mapping config tối thiểu: `rule_id`, version, source, marketplace, raw_category, predicate/evidence fields, canonical_subcategory, priority, review_status, reviewer/evidence reference. Taxonomy dictionary có `canonical_subcategory`, `main_category`, version, active; một subcategory chỉ có một parent. Quy tắc category không dùng đơn lẻ một keyword mơ hồ trong tên để override bằng chứng kỹ thuật.

Ưu điểm: đúng product type, không nhầm collection với loại sản phẩm. Hạn chế: coverage thấp giai đoạn đầu, cần nhãn manual. Gold sau này lọc đúng loại; tránh so sánh laptop với phụ kiện Apple.

## C. Silver Product Schema — hợp đồng đề xuất đúng 22 trường

Đây là schema v1 để phê duyệt, không phải schema đã tạo. `N` = required khi vào Products; `Y` = nullable có quality status ở bảng hỗ trợ. Chuỗi rỗng được chuẩn hóa NULL khi chỉ là placeholder đã xác minh. Không thêm bất kỳ metadata/specification column nào vào bảng này.

| # | Field | Spark SQL | Iceberg | NULL | Quy tắc |
|---|---|---|---|---|---|
| 1 | source | STRING | string | N | Có trong source registry, khớp input descriptor |
| 2 | marketplace | STRING | string | N | Mã theo source contract, không tự suy ra từ currency |
| 3 | category | STRING | string | Y | Canonical subcategory đã duyệt; unknown/conflict có lý do |
| 4 | item_id | STRING | string | Y | ID integer → chuỗi chính xác; không bỏ leading zero của string |
| 5 | brand | STRING | string | Y | Trim/alias đã duyệt; không đoán theo tên |
| 6 | sku | STRING | string | Y | Giữ case/leading zero; không bảo đảm unique |
| 7 | product_name | STRING | string | N | Chuỗi không trắng; Unicode NFC/whitespace có kiểm soát |
| 8 | original_price | DECIMAL(20,4) | decimal(20,4) | Y | Không âm; giữ 0 và warning ngữ nghĩa |
| 9 | discount_percent | DECIMAL(9,4) | decimal(9,4) | Y | 0–100 khi nghĩa phần trăm đã xác minh |
| 10 | price | DECIMAL(20,4) | decimal(20,4) | Y | Không âm; không FX, không fill giá từ lựa chọn khác |
| 11 | currency | STRING | string | Y | Mã currency được xác minh; cần cho so sánh giá |
| 12 | condition | STRING | string | Y | Alias nguồn → enum đã duyệt (`new`, `used`, `refurbished`…); unknown không tự new |
| 13 | stock_quantity | BIGINT | long | Y | Số nguyên 64 bit không âm; không cast số lẻ/trạng thái thành lượng |
| 14 | specifications | STRUCT, bên dưới | struct | Y | Theo category, bảo toàn unknown/conflict |
| 15 | description | STRING | string | Y | Text có nghĩa; HTML → text bằng parser xác định, bản gốc ở Bronze |
| 16 | rating | DECIMAL(12,4) | decimal(12,4) | Y | Giữ scale nguồn nếu xác minh; chưa biết scale thì NULL + raw/reason ở hỗ trợ |
| 17 | review_count | BIGINT | long | Y | Integer không âm; không lấy rating count nếu chưa biết ý nghĩa |
| 18 | is_pre_order | BOOLEAN | boolean | Y | Chỉ alias bool đã duyệt; NULL khác false |
| 19 | buying_options | ARRAY<STRING> | list<string> | Y | Không có null element; giữ enum nguồn nếu chưa biết nghĩa |
| 20 | image_url | STRING | string | Y | HTTP(S) hợp lệ; không tải ảnh để validate |
| 21 | product_url | STRING | string | Y | HTTP(S); giữ query/path variant, không tự bỏ query |
| 22 | crawler_at | TIMESTAMP_LTZ | timestamptz | N | Offset-aware → instant UTC; không thay bằng ingest date |

Ít nhất một identity candidate hợp lệ (`item_id` trong scope source/marketplace hoặc URL đã kiểm tra) phải tồn tại. Thiếu cả hai: quarantine; SKU đơn lẻ chưa đủ để nhận dạng. Có URL không có ID vẫn được giữ nhưng chưa được mặc định unique. Native numeric/string type lưu ở provenance để phát hiện collision khi hai dạng cùng cast thành string.

Decimal(20,4) có 16 chữ số phần nguyên. Parse từ token decimal/string theo adapter nguồn; không đi qua binary float. Kiểm tra precision/scale trước cast: excess scale/overflow → NULL ở trường optional + error evidence; không làm tròn âm thầm. Nếu giá trị hợp lệ cần >4 chữ số lẻ xuất hiện, dừng mở rộng adapter để đề nghị tăng scale trước khi sử dụng cho giá. `12.345`/`12,345` không được parse nếu thiếu quy tắc locale. CellphoneS discount string có `%` có thể parse sau khi xác minh semantics, không tự nhân/chia 100. Không tự tính lại discount hoặc original price.

Explicit `spark.sql.session.timeZone=UTC`, `spark.sql.timestampType=TIMESTAMP_LTZ`; kiểm thử read/write timezone. Naive timestamp không được giả định UTC+7. Hợp đồng Spark timestamp và collection type dựa trên [Spark 3.5.7 Data Types](https://spark.apache.org/docs/3.5.7/sql-ref-datatypes.html); Iceberg types đối chiếu [Iceberg specification](https://iceberg.apache.org/spec/). Không dùng variant/JSON type mới từ phiên bản khác.

### C1. Specifications

Chọn envelope struct thay vì một map string làm mất type, hoặc struct CPU/RAM cố định cho mọi sản phẩm:

```text
STRUCT<
  attributes: MAP<STRING, ARRAY<STRUCT<
    text_value: STRING,
    number_value: DECIMAL(24,6),
    boolean_value: BOOLEAN,
    unit: STRING,
    raw_paths: ARRAY<STRING>
  >>>,
  unmapped: MAP<STRING, STRING>
>
```

`unmapped` dùng JSON Pointer path làm key và giá trị JSON serialize có giữ native type, không stringify mọi scalar không phân biệt. Không đặt technical values vào top-level Products. `attributes` key là canonical key trong dictionary theo subcategory. Mỗi phần tử có đúng một value slot nonnull; unit bắt buộc cho quantity đã chuẩn hóa, không áp dụng cho text/bool. Arrays/maps không có null element/key. `raw_paths` là đường dẫn trong Bronze của thuộc tính, không phải confidence/quality metadata.

Nhiều giá trị hợp lệ (nhiều ổ đĩa/cổng) giữ array; hai nguồn raw mâu thuẫn cùng attribute giữ các candidates và gắn conflict ở quality. Gold chỉ được dùng giá trị không conflict theo eligibility. Không last-write-wins. Unknown đặc thù luôn ở `unmapped`; metadata như `parent_product_id`, `status`, footer không thành technical attribute. Vì Phong Vũ chỉ có ID, `attributes={}` có thể hợp lệ với warning `technical_specs_unavailable`.

| Subcategory | Raw key đã quan sát / đề xuất canonical | Quy tắc |
|---|---|---|
| laptops | `RAM` → `ram_capacity`, `Bộ vi xử lý` → `cpu_model`, `Ổ cứng` → `storage_description` | Không gán tổng RAM từ số GB đầu; chỉ parse capacity khi grammar đủ rõ |
| monitors | `Tần số quét màn`/`Tần số quét` → `refresh_rate`; `Độ phân giải` → `display_resolution` | Numeric Hz khi đơn vị rõ; resolution text trước khi parse dimension |
| desktop_pcs | CPU/GPU/RAM/storage; `psu_power` khi có bằng chứng | Không gán cấu hình từ các link sản phẩm tương tự trong description |
| smartphones/tablets | `Chip`, `RAM`, `Bộ nhớ trong`, `Camera sau`, `Pin` | Phân biệt storage/RAM; camera resolution khác display resolution |
| printers | `print_technology`, `print_speed`, `connectivity` khi tìm được raw path đúng | Hiện chưa đủ bằng chứng map các key UI FPT thành thông số máy in |
| cases/cooling/motherboards | `Socket`, `TDP`, `Hỗ trợ Mainboard`, `Kích thước` | Unit/context phụ thuộc loại sản phẩm; không suy ra CPU từ socket |

Dictionary: source + subcategory + raw JSON Pointer/key, canonical key, value type, unit, normalization rule/version, multiplicity, applicability, review status, evidence. Không tự promote 893 candidate rows từ EDA. Ví dụ EDA có `Độ phân giải màn hình = 400g`: tên key gợi ý đúng nhưng value sai dimension. `Pin` có thể là mAh, Wh hoặc thời lượng phút; không đổi mAh sang Wh nếu thiếu điện áp. GB/GiB không đồng nhất; không đổi TB sang GB theo hệ cơ số chưa xác minh.

Phân biệt trạng thái ở bảng quality: `missing` (thuộc tính mong đợi không có), `not_applicable` (dictionary nói không áp dụng), `unmapped` (có raw nhưng chưa có rule), `invalid_value`, `conflict`, `unsupported_unit`. Không ghi `not_applicable` chỉ vì thiếu dữ liệu. Description không tự động là nguồn ưu tiên để điền specs; extraction sẽ là rule riêng cần nhãn kiểm thử.

Ưu điểm envelope: typed quantities dùng được cho Gold, giữ unknown và multiplicity. Hạn chế: nested query phức tạp, cần test hashing và dimension; chưa có roundtrip test cấu trúc này. Phương án đơn giản hơn `MAP<STRING,STRING>` dễ triển khai nhưng Gold phải parse lại, không phù hợp mục tiêu so sánh số dài hạn. Struct cố định theo toàn bộ taxonomy nhiều null và cần schema evolution liên tục; không chọn.

### C2. Buying options

Giữ `ARRAY<STRING>` theo dữ liệu thật, chuẩn hóa whitespace/enum aliases có kiểm soát, giữ thứ tự nguồn. Không chuyển `FIXED_PRICE` thành payment method/trả góp. Null và empty array khác nhau. Nếu batch mới có object chứa giá/variant, quarantine field evidence và đề nghị schema nested version mới; không cast object sang chuỗi làm mất contract.

## D. Data Cleaning Strategy

### D1. NULL/NaN và quality outcomes

| Nhóm | Chấp nhận NULL / normalize | Khi cần review hoặc chặn |
|---|---|---|
| Nhận dạng | item_id/SKU/URL có thể thiếu từng phần; không sinh ID/SKU | Không có identity candidate → quarantine; ID/URL disagreement → review |
| Thông tin cơ bản | Brand/description/image/condition có thể thiếu; alias chỉ từ dictionary | Name/source/marketplace không hợp lệ → quarantine; category unknown → review và chặn type-specific Gold |
| Giá | Giữ NULL, không fill 0; invalid parse → NULL + raw/reason | Thiếu giá/currency hoặc giá 0 chưa rõ nghĩa → không eligible price ranking |
| Tồn kho/preorder | NULL là unknown; giữ false và 0 explicit | Tồn kho âm/fractional/nguồn không rõ → field error; không suy ra availability |
| Thông số | NULL khác object rỗng; unknown trong unmapped | Thiếu technical attrs → warning; không eligible filter yêu cầu thuộc tính đó |
| Đánh giá | NULL khác 0; scale theo source | FPT chưa rõ scale → rating NULL + review; không dùng để xếp hạng |
| Thời gian | Không điền từ giờ xử lý hoặc tên batch | crawler_at invalid/naive → quarantine, giữ nguồn cho review |

JSON NaN/Infinity là input không hợp lệ, không convert thành 0. Chuỗi `NaN`, `N/A`, `null` chỉ thành NULL ở field/adapter có quy tắc; ví dụ `N/A` trong một thông số có thể là not-applicable, không áp toàn cục. Mọi parse failure phải có raw locator, field/path, native value/type, rule/version và reason; không âm thầm loại dòng.

Bốn mức: `valid`, `valid_with_warnings`, `requires_manual_review`, `quarantined`. Main Products chứa các record có core identity/time/name hợp lệ, kể cả field optional thiếu/review; quarantine giữ dữ liệu không đạt core. Eligibility theo từng mục tiêu (`price_comparison`, `rating_ranking`, `attribute_filtering`) nằm ngoài Products, không dùng một điểm chất lượng tổng. Gold phải kiểm tra eligibility và published run; Silver không tạo Gold engine/API.

### D2. Grain, identity, dedup và lịch sử

**Grain Products: một quan sát offer đã chuẩn hóa tại `crawler_at`, giữ các quan sát thời gian khác nhau.** Hai quan sát hoàn toàn giống 22 giá trị có thể dùng chung một Products row, nhưng mọi source occurrence vẫn có lineage riêng. Không dùng `source,item_id` để overwrite lịch sử.

Ưu tiên identity candidate, không tự coi là unique key:

1. `(source, marketplace, item_id)` khi đã kiểm tra ID reuse/variant và native-type collision theo nguồn.
2. URL đầy đủ trong cùng source/marketplace khi ID thiếu và adapter chứng minh URL không gom variants. Không bỏ query; EDA có nhiều ID chung URL.
3. SKU chỉ là tín hiệu phụ đã kiểm chứng trong nguồn; brand/name/specs là evidence hỗ trợ review. Không dedup theo tên.

| Tình huống | Chính sách |
|---|---|
| Exact duplicate trong file/batch | Chỉ collapse khi toàn bộ 22 giá trị chuẩn hóa bằng nhau, gồm crawler_at và nested values; ghi duplicate_of/lineage mọi occurrence |
| Cùng ID nhưng giá/tồn kho/specs khác trong batch | Giữ hai observation; conflict nếu timestamp bằng nhau, không tự chọn record dài nhất |
| Khác ngày/batch, crawler_at khác | Giữ lịch sử kể cả giá chưa đổi |
| Trùng giữa crawl units | Trước hết phân loại từng product; canonical row bằng nhau mới collapse, category/giá khác thì giữ/review |
| Khác nhà cung cấp/marketplace | Giữ offers riêng dù tên/model/specs giống nhau |

Observation provenance ID = hash tuple versioned `[source, marketplace, input_logical_path, input_sha256, physical_line_number]`; giữ raw-line hash/native identity type, so tuple đầy đủ nếu hash trùng. Đây là ID của bằng chứng, không thêm vào Products.

Product row fingerprint = hash canonical serialization của đúng 22 giá trị typed; map keys sort, array order giữ nguyên, decimal/UTC/null encoding cố định. Chỉ là index hỗ trợ lineage; equality và collision check phải so đầy đủ payload. Hai rows chỉ khác trường NULL và rỗng không bằng nhau. Cùng file bytes ở batch/path khác vẫn có hai occurrence IDs.

Latest query về sau: group theo identity đã xác minh rồi chọn max crawler_at; tie mâu thuẫn phải review. Không tạo bảng latest vật lý ở giai đoạn này. Iceberg snapshots/time travel phục vụ rollback table state, không thay lịch sử business observations; không dùng expiration snapshot để định nghĩa retention lịch sử giá. Chưa cần SCD2 hoặc entity resolution xuyên nguồn.

## E. Silver Architecture

### E1. Các thành phần logic

```mermaid
flowchart TD
  B[Bronze / local validated inputs, read only] --> V[Verify manifest, marker, hash, scope]
  V --> T[Explicit parsing and source adapters]
  C[Versioned taxonomy and specification dictionaries] --> T
  T --> Q[Validation and conservative dedup]
  Q --> P[Products: exactly 22 fields, observation history]
  Q --> O[Observation outcomes and lineage]
  Q --> R[Field issues and quarantine evidence]
  P --> U[Run publication: snapshot references and reconciliation]
  O --> U
  R --> U
  U --> G[Data contract for future Gold; no Gold implementation]
```

| Bảng/config | Nội dung và quan hệ |
|---|---|
| `silver.products` | Đúng 22 cột ở C; không observation_id, batch_id, quality_score/main_category |
| Taxonomy/category/spec dictionaries | Config versioned ban đầu; có thể table khi cần query. Một subcategory → một parent; rule có reviewer/evidence |
| `observation_outcomes` | observation_id, input locator/hash/line, source category, native identity type, row fingerprint, outcome, reason summary, transformation/dictionary version. Nhiều occurrence → một Products row nếu exact duplicate |
| `quality_issues` | observation_id, field/path, code, severity, raw evidence locator, action, applicability/eligibility. Một observation → nhiều issue; cùng bảng có thể giữ quarantine parse evidence |
| `processing_runs` | Input set/config hashes, stage, counts, Products/outcome/quality snapshot IDs, publication status. Là discovery/commit receipt, không thay dữ liệu thật |

Join Products ↔ outcomes bằng fingerprint được tính lại từ 22 trường theo cùng serialization version + payload equality khi collision; không dựa vào `_file/_pos` vì compaction có thể đổi vị trí. Fingerprint không được coi là uniqueness constraint của Iceberg. Bảng hỗ trợ có schema riêng đúng phạm vi prompt; không đổi tên bảng observation pilot cũ thành Products.

Ưu điểm: giữ hợp đồng 22 trường, lineage đầy đủ, tách quality. Đổi lại: join và retry nhiều bảng khó hơn pilot một outcome table. Không giữ bản sao toàn Bronze trong mọi bảng; locator/hash là mặc định. Raw bytes chỉ sao chép trong quarantine nếu cần bảo toàn malformed line và theo retention đã duyệt.

### E2. Incremental, idempotency và lỗi giữa các commit

Chọn **batch incremental theo manifest/input fingerprint**, không dùng `crawler_at > max(timestamp)`; watermark thời gian bỏ sót batch tới muộn hoặc timestamp trùng. Unit đang crawl/partial không eligible. Local proof và remote proof là hai adapter admission riêng; chưa có proof remote thì chỉ gọi kết quả là local pilot.

Đề xuất một writer local, một scope transformation version:

1. Đóng băng input descriptors đã validate + hashes; load dictionaries đã duyệt. Input-set ID gồm semantic config/adapter/schema versions, không gồm giờ retry/absolute host path.
2. Parse/normalize/validate deterministic, tạo outcomes cho mọi physical line, staged products distinct theo toàn bộ 22 values. Core invalid đưa quarantine; không bỏ parse failure.
3. Insert-only MERGE Products theo **null-safe equality tất cả 22 trường** với canonical nested representation đã kiểm thử; không match chỉ ID/URL. Source MERGE phải được distinct trước. Quy mô lớn cần benchmark/chiến lược index riêng sau, chưa thêm hash column trái contract.
4. MERGE outcomes theo occurrence ID và quality issues theo occurrence ID + field/path + rule/version; matched identity nhưng payload khác thì fail. Lưu snapshot receipts.
5. Reconcile counts/lineage/rerun checks. Chỉ đánh dấu run `published` sau khi mọi component đạt kiểm tra và ghi đủ snapshot references.
6. Nếu crash trước publication: không công bố dữ liệu trực tiếp từ table head; retry cùng inputs/version, reread committed content, upsert phần thiếu, kiểm tra không có drift rồi publish. Nếu Products commit thành công nhưng mất response, phải so staged payload với table trước retry.

Iceberg bảo đảm commit từng bảng; **không giả định transaction atomic xuyên nhiều bảng**. Consumer phải đọc snapshot tuple của published run, kể cả khi table head có dữ liệu của run chưa xong. Initial single-writer serialization giúp tránh concurrent dedup race; production multiwriter chưa được chứng minh. Nếu consumer không thể pin snapshots thì đây là blocker phải giải quyết, không được quảng cáo exactly-once.

`MERGE` qua SQL trên Spark 3.5 cần Iceberg Spark extensions; Iceberg không tự bảo đảm uniqueness. Tham khảo [Iceberg 1.10 Spark writes](https://iceberg.apache.org/docs/1.10.0/spark-writes/) và [identifier-field constraints](https://iceberg.apache.org/spec/#identifier-field-ids). Nested equality/null handling phải có integration test trước lựa chọn triển khai cuối.

Thay dictionary/transformation có thể đổi canonical row: chạy target version mới có namespaced support tables; không append bản tái chuẩn hóa vào cùng target như observation mới. Chưa đề nghị production migration hoặc SCD. Giữ bảng/version cũ đến khi có retention được duyệt.

### E3. Lưu trữ và tài nguyên

Tận dụng runtime local đã có trong `silver_dev`; [Checkpoint B](../../silver_dev/CHECKPOINT_B_RESULTS.md) báo Spark/PySpark 3.5.7, Scala 2.12.18, Java 17, Hadoop 3.3.4, Iceberg 1.10.0 đã smoke synthetic. Đây không phải chứng nhận schema/business flow mới. Không nâng phiên bản hoặc tạo service mới cho review này.

Pilot 279 quan sát Hoàng Hà laptop/ba ngày có input hashes sẵn, đủ kiểm tra history nhưng không đại diện taxonomy/mixed ID. Bắt đầu unpartitioned cho pilot, sau đó benchmark full 59.991 observations; chỉ chọn `days(crawler_at)`/source partition khi số liệu file size/pruning chứng minh cần, tránh source × category × ngày tạo nhiều file nhỏ.

Đề xuất giữ các guard đã có: một Spark job, 2 CPU, giới hạn container 3,5 GiB, tối thiểu 4 GiB available ở host và WSL trước chạy. Target output file tạm 64–128 MiB để benchmark, không phải SLA đã đo. Không chạy toàn corpus bằng driver collect/Pandas; đọc input streaming, Spark dùng distributed expressions, dictionary nhỏ mới broadcast. Không copy 19 GB raw để xử lý 60 nghìn product observations. Spill/warehouse chỉ ở dev workspace, ghi peak RSS/cgroup, spill bytes, runtime, file counts/disk growth; dừng khi gate không đạt, không tự dừng Airflow/VM hay hạ threshold.

## F. Testing Plan và acceptance criteria

Review này **chỉ thực thi profiling và kiểm tra tài liệu**, không chạy transformation/Iceberg tests. Kết quả smoke lịch sử không được tính thành test mới.

| Lớp kiểm thử sau phê duyệt | Ca bắt buộc | Điều kiện chấp nhận |
|---|---|---|
| Schema | Đủ/tên/thứ tự 22 fields, explicit nested schema/nullability; extra/missing fields | Products đúng 22 ở DataFrame, DDL và readback; zero silent drops |
| Unit parsing | String `001`, integer 1/string `1`, decimal excess scale/overflow, locale ambiguous, NaN/Infinity, null vs false/0 | Không mất leading zero/precision; mọi invalid parse có reason |
| Category | Direct mappings, mixed Apple/clearance/storage, rule conflicts, unit/category mới | 100% mappings được dùng có review/version; unknown không bị ép category |
| Specifications | RAM `8+8`, maximum vs installed, metadata-only, footer, missing/N/A, mAh/Wh, duplicate raw keys, incompatible unit | Không overwrite collision, không suy diễn tổng/đổi dimension; unknown được giữ |
| Identity/dedup | Same file duplicate, cross-unit membership, multiple IDs one URL, different suppliers, forced fingerprint collision | Chỉ collapse exact equal observations; không mất offer/variant/history |
| PySpark/Iceberg | Decimal/string/timestamp/nested roundtrip, nullable comparisons, nonnull elements, SQL MERGE | Type/value giữ đúng; actual stored schema khớp contract |
| Incremental | Late batch, same timestamp different values, new category/source, failed unit chưa hoàn tất | Late data được nhận; failed/partial không vào admitted set |
| Retry/recovery | Rerun same input, interruption trước/sau Products commit và trước publish, ledger conflict | Logical rows không tăng vì retry; không publish incomplete snapshot tuple |
| History/latest | Cùng offer ba ngày, giá đổi và không đổi, timestamp tie | Giữ mọi thời điểm; tie conflict không chọn tùy tiện |
| Lineage/accounting | Malformed JSON/UTF-8, blank physical line, parse failures, collapsed duplicate occurrences | Mọi physical line có terminal outcome và nguồn truy được; tất cả Products có lineage |
| Safety/resources | Hash before/after, read-only binds, disk/RAM/spill/CPU, chạy pilot rồi full corpus | Zero source writes/hash drift; guard cũ không bị giảm; resource evidence trong báo cáo |

Accounting: `physical_lines = retained_occurrences + duplicate_occurrences + quarantined_occurrences + parse_failure_occurrences + explicitly_ignored_blank_lines`; mỗi line chỉ thuộc một terminal bucket. `requires_manual_review` là quality state, không cộng thêm một lần vào accounting. Products rows có thể ít hơn retained+duplicate occurrences; lineage ghi quan hệ nhiều-một.

Quality metrics bắt buộc theo source/category/batch: null/empty/invalid riêng, admission failures, canonical-category coverage, unknown/conflict counts, specs key coverage và technical-attribute completeness, identity conflicts, duplicate occurrences, history counts, eligibility cho price/rating/attrs. Coverage category = mapped observations / admitted parsed observations; dictionary coverage báo riêng, không lấy 72 unit làm denominator sản phẩm. Specs coverage cần chỉ rõ technical keys applicable đã mapping / technical keys observed, không tính metadata/footer và không biến non-empty object thành 100% technical coverage.

Acceptance cứng: 100% line accounting/lineage; zero silent parse error; zero cross-supplier merge; không mất lịch sử timestamp khác; rerun giữ logical content; source hash không đổi; unapproved mapping không được thực thi. Chưa đặt mục tiêu category/spec coverage 95% hoặc 100% khi thiếu nhãn. Coverage/latency/RAM SLA chính thức cần baseline pilot và lựa chọn của người dùng; unresolved không được coi là pass.

Pilot rollout sau duyệt: Hoàng Hà laptop → Thuận monitor/linh kiện → CellphoneS mixed IDs/nested → Phong Vũ collections/metadata-only → FPT scale/UI → Phúc Anh khi input đã validate; eBay tách scope. Mỗi bước có report và gate riêng, không triển khai đồng loạt toàn taxonomy.

## G. Risks and Decisions

### G1. Điểm khác thiết kế cũ và lựa chọn cần xác nhận

[Schema pilot 21/10](../../eda/reports/silver_design_20261021/03_SILVER_SCHEMA_CONTRACT.md) là outcome table nhiều cột, chủ yếu giữ raw, không đáp ứng Products 22 trường mới. Giữ nó như tài liệu lịch sử; đề xuất ở đây chỉ thay hướng thiết kế business Products, **chưa sửa schema hoặc runtime cũ**. Không kế thừa phê duyệt environment thành phê duyệt contract mới.

| ID | Quyết định cần duyệt | Khuyến nghị và tradeoff |
|---|---|---|
| D1 | Grain/22 fields | Products lưu observation history đúng 22 trường; sidecars chứa lineage/quality. Exact identical observations có thể coalesce nhưng không mất occurrences |
| D2 | Taxonomy | Duyệt dictionary hai cấp ở B như candidate v1; từng mapping cần evidence; unknown=NULL. Giữ software/home appliances như prompt, chưa tự mở thêm cấp |
| D3 | Nested specifications | Envelope typed attributes + unmapped; phức tạp hơn map string nhưng tránh parse lại ở Gold. Mọi collision/unknown giữ evidence |
| D4 | Optional/core fields | Core source/marketplace/name/time + identity candidate; optional invalid → NULL kèm reason, field eligibility. Có review record trong Products, consumer bắt buộc join quality |
| D5 | Precision/semantics | Decimal(20,4), rating scale nguồn không tự đổi; FPT rating chưa rõ thì NULL. Nếu cần hỗ trợ precision lớn hơn phải điều chỉnh trước admission adapter |
| D6 | Retry/publication | Single-writer, full-row null-safe MERGE, published snapshot tuple; đổi transformation tạo target version mới. Chi phí nested equality/multi-table recovery cần integration proof |
| D7 | Nguồn và readiness | Pilot local Hoàng Hà trước; remote Bronze và Phúc Anh/eBay chưa được coi đã xác minh. Không chặn thiết kế vì remote chưa sẵn nhưng không gọi pilot là production-ready |
| D8 | Mục tiêu đo lường | Giữ guard 2 CPU/3,5 GiB, 4 GiB headroom; đặt coverage/performance SLA sau baseline nhãn. Retention business/quarantine và snapshot pinning cần duyệt trước vận hành dài hạn |

Rủi ro ưu tiên: mapping sai collection/variant; nhầm metadata thành technical specs; rating/tồn kho placeholder; missing price/currency; multi-table commit visibility; native ID cast collision; precision/timezone; schema drift ở batch mới. Giải pháp tương ứng ở B–F là **đề xuất**, chưa phải năng lực đã test của pipeline.

### G2. Đánh giá readiness

- **Đủ bằng chứng để duyệt thiết kế và chuẩn bị pilot có giới hạn**: có 126 input hashes đã đối chiếu, contract 22 field nguồn, runtime synthetic smoke và ba ngày Hoàng Hà laptop.
- **Chưa sẵn sàng phục vụ Gold trên toàn bộ dữ liệu**: chưa có mapping được duyệt, specs của nguồn lớn nhất không có technical attributes, FPT semantics chưa rõ, remote chưa xác minh, contract mới chưa có integration/recovery test.
- Chưa triển khai Gold/recommendation/LLM, WebUI API/database, SCD2, entity resolution xuyên nhà cung cấp, migration production, hạ tầng Docker mới hoặc thay đổi VM.

**Dừng tại review này. Chỉ chuyển implementation sau khi người dùng phê duyệt các lựa chọn D1–D8 hoặc điều chỉnh chúng.** Ranh giới phê duyệt này xuất phát trực tiếp từ mục 14 của yêu cầu mới, không phải yêu cầu bổ sung từ skill.

## Tái tạo và kiểm tra artifact

Từ root repository, chạy `.\.venv\Scripts\python.exe -B docs/silver_design_review_20261023/profile_inputs.py`. Chỉ đọc validated paths trong inventory 22/10; hash/count lệch sẽ fail thay vì trộn live data. Cần input local còn tồn tại. Các báo cáo sinh lại ghi trong thư mục review này; không gọi crawler, sửa source hoặc ghi Iceberg.

Lần review: full scan **126 file / 59.991 rows**, mapping review **72 rows**, missingness **2.772 rows**, historical input hash mismatch **0**. Phân tích mới không tái đo full identity collisions hoặc chạy lại notebooks; các con số identity candidate vẫn là sample EDA 20/10. Không dùng kết quả từ snapshot khác để lấp khoảng trống.
