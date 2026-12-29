# Docker, lưu trữ HDFS, Spark SQL và ước lượng dung lượng

`feat/hdfs-sparksql` -> `main`

## Nội dung
- Thay image `bitnami/spark:3.4.0` (không còn kéo được) bằng image build từ `apache/spark:3.4.0-python3`.
- Script khởi động stack và smoke test.
- Raw TXT và Parquet trên HDFS; Kafka -> HDFS bằng Structured Streaming, đã thử restart.
- Spark SQL: external table, 5 query, kiểm tra độc lập, demo.
- Ước lượng dung lượng và hướng dẫn chạy (`docs/storage/`).

File cũ duy nhất bị sửa: `docker-compose.yml` (chỉ hai service Spark). Còn lại là file mới.

## Kiểm tra
- `hdfs_pipeline.ps1` chạy trọn một lượt trên dữ liệu đã có: 48 phút, 4.883.723 dòng, 904.488.436 lượt vào, 280.000/280.000 offset đúng một lần.
- `tests/storage`: 12/12 pass trong container.
- Test-merge với `origin/main` (`3e3c88c`): không có conflict; `main` chưa có commit mới kể từ khi tách branch. Nếu có thay đổi mới trên `main` trước khi merge thì cần kiểm tra lại.

## Cần lưu ý khi review
- Chưa chạy trọn quy trình từ volume trống.
- Tạo image lần đầu cần mạng (Maven Central cho JAR Kafka, có kiểm tra SHA-1).
- Spark đọc code từ mount; đổi tên hoặc chữ ký hàm trong `clean_turnstile.py` / `entity_resolution.py` có thể làm hỏng `src/storage` và `src/query`. Số 4.883.723 và 904.488.436 sẽ đổi nếu luật làm sạch đổi.

## Blocker còn mở
Người phụ trách được **đề xuất** theo bảng phân công trong `docs/report.tex`; cần nhóm xác nhận. Chi tiết: `docs/storage/blockers.md`.

| ID | Vấn đề | Mức ảnh hưởng | Người phụ trách (đề xuất) |
|---|---|---|---|
| B1 | Producer gửi event sai thứ tự, watermark drop phần lớn | Cao: số realtime sai | Nguyễn Bá Hoàng (producer), Nguyễn Đình Hoàng (watermark) |
| B2 | Elasticsearch ghi trùng document | Cao: tổng trên dashboard sai | Bế Đình Hoàng Long, Nguyễn Đình Hoàng |
| B3 | Không import được Kibana dashboard | Cao: thiếu demo dashboard | Bế Đình Hoàng Long |
| B4 | 20.000 event đầu chỉ một ga; nhánh alert chưa kiểm chứng | Trung bình | Nguyễn Bá Hoàng |
| B5 | Checkpoint stream processor là path tương đối | Thấp (đã đi vòng) | Nguyễn Đình Hoàng |
| B6 | README ghi image và lệnh cũ | Trung bình (xem `report_snippets.md`) | Bế Đình Hoàng Long |
| B7 | Job làm sạch sinh 32.691 file nhỏ, chạy 38 phút | Trung bình | Nguyễn Đình Hoàng |
| B8 | Engine Spark và local lọc khác nhau (482 dòng) | Thấp, nhưng số trong báo cáo cần thống nhất | Nguyễn Đình Hoàng |
| B9 | Ít nhất ba tên ga map sai | Trung bình: số theo ga sai | Nguyễn Bá Hoàng |
