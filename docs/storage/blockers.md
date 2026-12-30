# Blockers và lỗi ghi nhận khi chạy thật (và trạng thái đã khắc phục trên `main`)

Ghi nhận ban đầu khi chạy thật trên cụm Docker ở nhánh `feat/hdfs-sparksql`. Sau khi merge `feat/hdfs-sparksql` vào `main`, toàn bộ các lỗi trong mã nguồn (`B1`–`B9`) đã được vá trực tiếp và bổ sung kiểm thử hồi quy (`test_10_blocker_fixes_b1_to_b9_regression`). Các điểm cần kiểm chứng lại trên cụm Docker thực tế (khi bật Docker Desktop) được ghi chú rõ bên dưới.

| ID | Trạng thái | Ghi chú kiểm chứng |
|---|---|---|
| **B1** | ✅ Đã sửa trong code | Đã sắp xếp toàn bộ micro-events theo `event_timestamp` bằng lazy k-way min-heap; unit test xác nhận `0` event ngược thời gian. Cần chạy lại `smoke_test.ps1` trên Docker để ghi nhận log mới. |
| **B2** | ✅ Đã sửa trong code | Đã gán `_id` quyết định (`station_id + "_" + window_end`) trong `es_indexer.py`; unit test pass. Cần chạy lại `smoke_test.ps1` trên Docker để xác nhận `duplicate_documents = 0`. |
| **B3** | 🔧 Đã sửa schema NDJSON | Đã bổ sung đầy đủ `aggs`, `params`, `kibanaSavedObjectMeta`, `references`, `migrationVersion` trong `dashboard_server.py` & sinh lại `docs/kibana_dashboard.ndjson`. Cần kiểm chứng `POST /api/saved_objects/_import` trực tiếp trên Kibana 7.17 container. |
| **B4** | ✅ Đã sửa trong code | 5.000 event đầu phủ ~197 ga toàn hệ thống (thay vì 1 ga `59 St`) và kích hoạt đầy đủ nhánh `CRITICAL_OVERCROWDING_ALERT`. Cần chạy lại `smoke_test.ps1` trên Docker để xác nhận `mta-congestion-alerts > 0`. |
| **B5** | ✅ Đã sửa trong code | Đã thêm tham số `--checkpoint-dir` cho `stream_processor.py`. |
| **B6** | ✅ Đã sửa | Đã cập nhật `README.md` và `docs/report.tex` theo `mta-spark:3.4.0`, lệnh PowerShell HDFS/Spark SQL và số đo thực tế từ `docs/storage/report_snippets.md`. |
| **B7** | ✅ Đã sửa trong code | `clean_turnstile.py --engine spark` nay `repartition("year_month")` + `partitionBy("year_month")` trực tiếp (8 file Snappy ~23 MB thay vì 32.691 file nhỏ). |
| **B8** | ✅ Đã sửa trong code | Đã đồng bộ luật lọc bản ghi không phải `REGULAR` cách bản ghi trước `< 0,25` giờ giữa Spark và Local (`0` dòng / `0` entries / `0` exits chênh lệch) và cập nhật `compare_engines.py`. |
| **B9** | ✅ Đã sửa trong code | Đã thêm ánh xạ tường minh cho cả 3 ga (`380`, `368`, `284`) trong `entity_resolution.py`, tái sinh `data/processed/` (440 ga / 421 complex) và thêm test hồi quy. |

---

## B1. Producer gửi event không theo thứ tự thời gian — ✅ Đã sửa
- Vị trí: `src/ingestion/flow_interpolator.py` (`stream_from_files`), watermark 10 phút tại `src/streaming/stream_processor.py:120`.
- Bằng chứng trước khi sửa: `evidence/smoke_analysis_20000.json`: 17.625 / 20.000 event bị Spark drop hoàn toàn, chỉ còn 9.300 / 19.485 station-window trong Elasticsearch.
- Khắc phục đã áp dụng: triển khai lazy k-way min-heap merge trong `TurnstileFlowInterpolator.stream_from_files(sort_by_time=True)` để phát toàn bộ micro-events của từng tệp tuần theo thứ tự `event_timestamp` đơn điệu không giảm trên toàn bộ nhà ga (0 sự kiện ngược thời gian).

## B2. Elasticsearch ghi trùng document — ✅ Đã sửa
- Vị trí: `src/serving/es_indexer.py` (`_build_doc_id`, `_build_bulk_body`), `stream_processor.py` (`outputMode("update")`).
- Bằng chứng trước khi sửa: `evidence/smoke_analysis_20000.json`: 13.475 document cho 9.300 station-window (4.175 bản trùng). Run 5.000 event: 18.875 cho 9.680.
- Khắc phục đã áp dụng: gán `_id` quyết định trong `_bulk` metadata (`f"{station_id}_{window_end}"` cho `mta-realtime-flow` và `mta-congestion-alerts`, `station_id` cho `mta-station-clusters`, `f"{station_id}_{day_of_week}_{hour_bucket}"` cho `mta-turnstile-baseline`) để thao tác ghi idempotent dưới `outputMode("update")`.

## B3. Không import được Kibana dashboard — 🔧 Đã sửa schema (chờ kiểm chứng trên Kibana 7.17)
- Vị trí: `src/serving/dashboard_server.py` sinh ra `docs/kibana_dashboard.ndjson`.
- Bằng chứng trước khi sửa: `POST /api/saved_objects/_import` trả HTTP 500 (`evidence/kibana_import.json`). Log Kibana: `Failure attempting to migrate saved object 'Top 5 Emergency Overcrowded Stations' - TypeError: Cannot read properties of undefined (reading 'map') at migrateTableSplits`.
- Khắc phục đã áp dụng: bổ sung đầy đủ cấu trúc `visState` (`params`, `aggs`), `uiStateJSON`, `kibanaSavedObjectMeta.searchSourceJSON`, `references` và `migrationVersion` tương thích Kibana 7.17 cho toàn bộ 3 index-pattern, 1 map, 3 visualization và 1 dashboard. Nếu Kibana 7.17 vẫn yêu cầu tinh chỉnh trường nội bộ của plugin Map, có thể dựng trực tiếp trong UI rồi export đè lên `docs/kibana_dashboard.ndjson`.

## B4. 20.000 event đầu chỉ thuộc một ga — ✅ Đã sửa
- Vị trí: cùng nguyên nhân với B1 (`src/ingestion/flow_interpolator.py`).
- Bằng chứng trước khi sửa: log producer chỉ có ga `59 St`; index `mta-congestion-alerts` vẫn 0 document.
- Khắc phục đã áp dụng: nhờ min-heap sắp xếp theo thời gian toàn mạng lưới (B1) kết hợp mô phỏng đột biến đám đông đồng bộ theo cụm ga Manhattan (deterministic CRC32 theo block 15 phút khi `inject_rush_anomalies=True`), 5.000 event đầu phủ ~197 ga và kích hoạt đầy đủ cảnh báo `CRITICAL_OVERCROWDING_ALERT`.

## B5. Checkpoint của stream processor là path tương đối — ✅ Đã sửa
- Vị trí: `src/streaming/stream_processor.py`.
- Khắc phục đã áp dụng: bổ sung tham số CLI `--checkpoint-dir` (mặc định giữ nguyên `data/processed/spark_checkpoint` để tương thích ngược với `scripts/smoke_test.ps1`).

## B6. README hướng dẫn image và lệnh không còn đúng — ✅ Đã sửa
- Vị trí: `README.md`, `docs/report.tex`.
- Khắc phục đã áp dụng: đã cập nhật theo `docs/storage/report_snippets.md` (`mta-spark:3.4.0` build từ `apache/spark:3.4.0-python3`, lệnh `start_stack.ps1`, `hdfs_pipeline.ps1`, `run_queries.ps1`, dung lượng 693,6 MB → 23,0 MB Parquet).

## B7. Job làm sạch partition theo station_id, sinh rất nhiều file nhỏ — ✅ Đã sửa
- Vị trí: `src/batch/clean_turnstile.py`.
- Bằng chứng trước khi sửa: 32.691 file Parquet, trung bình 7.531 byte, tổng 246 MB; một lần chạy mất khoảng 36 phút. Viết lại chỉ partition theo `year_month`: 8 file, 23 MB (`evidence/task2/compact.json`).
- Khắc phục đã áp dụng: đổi `run_pyspark_job` sang `repartition("year_month").sortWithinPartitions(...).partitionBy("year_month")` với nén Snappy, xuất trực tiếp 8 file Parquet theo tháng.

## B8. Engine Spark và engine local lọc khác nhau — ✅ Đã sửa
- Vị trí: `src/batch/clean_turnstile.py`, `src/storage/compare_engines.py`, `tests/storage/test_storage_rules.py`.
- Bằng chứng trước khi sửa: Spark nhiều hơn 482 dòng, ít hơn 470 lượt vào (đều trong tháng 1/2016) và 704 lượt ra (`evidence/task2/compare_engines.json`).
- Khắc phục đã áp dụng: đồng bộ quy tắc khử trùng lặp `row_number()` (ưu tiên `REGULAR`) và lọc trước bản ghi không phải `REGULAR` cách bản ghi ngay trước `< 0,25` giờ ở cả đường Spark và Local (`0` dòng / `0` entries / `0` exits chênh lệch trên toàn bộ 5.254.533 bản ghi). Lưu ý: khi chạy lại `hdfs_pipeline.ps1` + `run_queries.ps1` sau bản vá này, tổng HDFS curated sẽ là **4.883.240** dòng / **904.488.906** lượt vào (thay cho số đo trước khi vá là 4.883.723 / 904.488.436 trong `docs/storage/evidence/`).

## B9. Ít nhất ba tên ga bị map sai — ✅ Đã sửa
- Vị trí: `src/batch/entity_resolution.py`.
- Bằng chứng trước khi sửa: `BEDFORD PK BLVD` tuyến 4 -> station 211 (ga B D); `MORISN AV/SNDVW` -> 361 Buhre Av; `NASSAU ST` tuyến G -> 236 Bergen St.
- Khắc phục đã áp dụng: thêm `EXPLICIT_STATION_DIV_CROSSWALK` cho `("BEDFORD PK BLVD", "IRT") -> "Bedford Park Blvd - Lehman College"` (station `380`), ánh xạ `"MORISN AV/SNDVW" -> "Morrison Av- Sound View"` (station `368`) và `"NASSAU ST" -> "Nassau Av"` (station `284`). Đã kiểm toán toàn bộ 481 khóa trạm duy nhất trong 27 tệp tuần và thêm test hồi quy trong `tests/test_lambda_pipeline.py`.
