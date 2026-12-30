# Blockers và lỗi trong code của các thành viên khác

Ghi nhận khi chạy thật. Các file này **không** bị sửa.

## B1. Producer gửi event không theo thứ tự thời gian
- Vị trí: `src/ingestion/flow_interpolator.py:171-233` (phát hết một tuần của từng turnstile rồi mới sang turnstile khác), watermark 10 phút tại `src/streaming/stream_processor.py:120`.
- Bằng chứng: `evidence/smoke_analysis_20000.json`: 17.625 / 20.000 event bị Spark drop hoàn toàn, chỉ còn 9.300 / 19.485 station-window trong Elasticsearch.
- Đề xuất: sort event theo `event_timestamp` trên toàn bộ turnstile trước khi gửi.

## B2. Elasticsearch ghi trùng document
- Vị trí: `src/serving/es_indexer.py:166` (bulk không có `_id`), `stream_processor.py:207` (`outputMode("update")`).
- Bằng chứng: `evidence/smoke_analysis_20000.json`: 13.475 document cho 9.300 station-window (4.175 bản trùng). Run 5.000 event: 18.875 cho 9.680.
- Đề xuất: `_id = station_id + "_" + window_end`.

## B3. Không import được Kibana dashboard
- Vị trí: `src/serving/dashboard_server.py:764-766` sinh ra `docs/kibana_dashboard.ndjson`.
- Bằng chứng: `POST /api/saved_objects/_import` trả HTTP 500 (`evidence/kibana_import.json`). Log Kibana: `Failure attempting to migrate saved object 'Top 5 Emergency Overcrowded Stations' - TypeError: Cannot read properties of undefined (reading 'map') at migrateTableSplits`.
- Đề xuất: dựng visualization trong Kibana 7.17 rồi export, không viết tay NDJSON.

## B4. 20.000 event đầu chỉ thuộc một ga
- Vị trí: cùng nguyên nhân với B1.
- Bằng chứng: log producer chỉ có ga `59 St`; index `mta-congestion-alerts` vẫn 0 document, nên **nhánh alert chưa được kiểm chứng end-to-end**.

## B5. Checkpoint của stream processor là path tương đối
- Vị trí: `src/streaming/stream_processor.py:35`.
- Cách đi vòng (không sửa code): submit với `spark.hadoop.fs.defaultFS=hdfs://namenode:9000`, checkpoint nằm tại `/user/spark/data/processed/spark_checkpoint`.
- Đề xuất: thêm tham số `--checkpoint-dir`.

## B6. README hướng dẫn image và lệnh không còn đúng
- Vị trí: `README.md:128-129` (`bitnami/spark:3.4.0`), `README.md:212-220` (`spark-submit` từ host với `localhost`).
- Đề xuất: dùng đoạn thay thế trong `report_snippets.md` (viết ở cuối dự án).

## B7. Job làm sạch partition theo station_id, sinh rất nhiều file nhỏ
- Vị trí: `src/batch/clean_turnstile.py:371` (`partitionBy("year_month", "station_id")`).
- Bằng chứng: 32.691 file Parquet, trung bình 7.531 byte, tổng 246 MB; một lần chạy mất khoảng 36 phút. Viết lại chỉ partition theo `year_month`: 8 file, 23 MB (`evidence/task2/compact.json`).
- Cách đi vòng (đã làm): `src/storage/curated.py compact`.
- Đề xuất: chỉ `partitionBy("year_month")`.

## B8. Engine Spark và engine local lọc khác nhau
- Vị trí: `src/batch/clean_turnstile.py:515` bỏ bản ghi không phải REGULAR cách bản ghi trước dưới 0,25 giờ; đường Spark (dòng 343-350) không có luật này.
- Bằng chứng: Spark nhiều hơn 482 dòng, ít hơn 470 lượt vào (đều trong tháng 1/2016) và 704 lượt ra. Luật này giải thích toàn bộ chênh lệch (`evidence/task2/compare_engines.json`).
- Đề xuất: thêm cùng điều kiện vào đường Spark.

## B9. Ít nhất ba tên ga bị map sai
- Vị trí: `src/batch/entity_resolution.py` (hàm `resolve`, dòng 487 trở đi).
- Bằng chứng: `BEDFORD PK BLVD` tuyến 4 -> station 211 (ga B D); `MORISN AV/SNDVW` -> 361 Buhre Av; `NASSAU ST` tuyến G -> 236 Bergen St.
- Ảnh hưởng: số liệu theo ga/complex của 211, 361, 236 và các ga đúng. Borough vẫn đúng. Xem `query_results/README.md`.
- Đề xuất: thêm ánh xạ tường minh cho ba trường hợp và rà lại các tên còn lại.
