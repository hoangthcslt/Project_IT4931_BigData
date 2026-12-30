# Ước lượng dung lượng lưu trữ

Số đo lấy sau lần chạy đầy đủ `hdfs_pipeline.ps1` (Task 4). Output gốc: `evidence/task4/storage_measurements.txt`.
Đơn vị thập phân: 1 MB = 10^6 byte, 1 GB = 10^9 byte.

## 1. Giá trị đo được

| Thành phần | Byte | Số bản ghi | Byte/bản ghi | Lệnh đo |
|---|---:|---:|---:|---|
| Raw TXT (27 file) | 693.601.920 | 5.254.533 dòng | 132,0 | `Get-ChildItem data\archive\TurnstileData\turnstile_*.txt \| Measure-Object Length -Sum` |
| Curated Parquet Snappy (8 file) | 23.044.683 | 4.883.723 interval | 4,72 | `hdfs dfs -du -s /mta/curated/turnstile` |
| Stream Parquet (file dữ liệu) | 11.495.723 | 280.000 event | 41,06 | `hdfs dfs -du /mta/stream/raw` (tổng cả `_spark_metadata` và 2 file mồ côi: 11.508.883) |
| Checkpoint streaming | 19.868 | - | - | `hdfs dfs -count /mta/stream/checkpoint` |
| Kafka topic `mta-turnstile-stream` | 120.219.751 | 280.000 event | 429,4 | `kafka-log-dirs --bootstrap-server kafka:29092 --describe --topic-list mta-turnstile-stream` |
| Elasticsearch `mta-realtime-flow` | 1.989.254 | 18.585 document | 107,0 | `curl "localhost:9200/_cat/indices?v&bytes=b"` |

Ghi chú:
- Lệnh `hdfs`, `kafka-*` chạy bằng `docker compose exec -T namenode` / `kafka`.
- Raw TXT đo trên Windows (xuống dòng CRLF). Bản checkout trên Linux (LF) nhỏ hơn khoảng 1 byte mỗi dòng.
- Index Elasticsearch chứa dữ liệu của các lần smoke test, gồm cả document trùng (blockers.md, B2). Các index `mta-congestion-alerts`, `mta-turnstile-baseline`, `mta-station-clusters` đang rỗng. Index hệ thống của Elasticsearch/Kibana không tính.
- Event trong Kafka và stream Parquet là **dữ liệu mô phỏng** (nội suy từ interval 4 giờ), không phải dữ liệu quan sát.

## 2. Raw so với Parquet

693,6 MB raw -> 23,0 MB curated: **nhỏ hơn khoảng 96,7%** (`1 - 23.044.683 / 693.601.920 = 0,9668`).

Đây **không phải tỷ lệ nén thuần**: số dòng đã bị lọc (5.254.533 -> 4.883.723; bỏ PATH/RIT, lỗi bộ đếm, dòng đầu của mỗi turnstile...) và cột đã đổi (bộ đếm cộng dồn được thay bằng delta, thêm thông tin ga). Phần giảm đến từ cả lọc, đổi schema, mã hoá cột Parquet và Snappy.

## 3. Dự báo 1, 3, 5 năm (ước lượng)

### Giả định
1. Lượng dữ liệu mỗi tuần giữ như 27 tuần đã đo (26/12/2015 - 01/07/2016); tăng tuyến tính, không tăng trưởng hành khách, không thêm ga hay turnstile.
2. Byte/bản ghi không đổi.
3. Giữ toàn bộ dữ liệu, không xoá theo hạn (trừ Kafka).
4. Replication 3 = nhân 3 dung lượng.
5. Không tính metadata NameNode, log, output tạm (job làm sạch gốc ghi tạm khoảng 246 MB cho 27 tuần).

### Công thức
`Dung lượng(N năm) = Dung lượng đo được x (N x 365,25 / 7) / 27 x R`

Hệ số `(N x 365,25 / 7) / 27`: 1 năm = 1,9325; 3 năm = 5,7976; 5 năm = 9,6627. `R` là số bản sao.

### Dữ liệu thật (raw + curated)

| | 27 tuần (đo) | 1 năm | 3 năm | 5 năm |
|---|---:|---:|---:|---:|
| Raw, R=1 | 693,6 MB | 1,34 GB | 4,02 GB | 6,70 GB |
| Curated, R=1 | 23,0 MB | 45 MB | 134 MB | 223 MB |
| **Tổng, R=1** | 716,6 MB | **1,39 GB** | **4,16 GB** | **6,93 GB** |
| **Tổng, R=3** | 2,15 GB | **4,16 GB** | **12,47 GB** | **20,77 GB** |

Cột "27 tuần" với R=3 là phép nhân, không phải giá trị đo (cụm chạy R=1).

## 4. Dòng event mô phỏng đầy đủ (ước lượng, dữ liệu mô phỏng)

### Cơ sở
Chạy bộ nội suy `flow_interpolator.py` (bước 5 phút, seed 42, giống mặc định của producer) trên **một tuần** `turnstile_160312.txt`, không gửi vào Kafka: **6.065.914 event**, JSON trung bình 422,6 byte (lấy mẫu 1/100).

- 27 tuần: khoảng 163,8 triệu event.
- 1 năm: `6.065.914 x 52,18 = 316,5 triệu event`.

Giả định: mọi tuần sinh số event như tuần mẫu; byte/event trong Parquet và Kafka bằng giá trị đo trên 280.000 event (lấy từ đầu tuần `160102`).

### Stream Parquet trên HDFS (giữ mãi)
`event mỗi năm x N x 41,06 byte x R`

| | 1 năm | 3 năm | 5 năm |
|---|---:|---:|---:|
| Số event | 316,5 triệu | 949,5 triệu | 1,58 tỷ |
| R=1 | 13,0 GB | 39,0 GB | 65,0 GB |
| R=3 | 39,0 GB | 117,0 GB | 194,9 GB |

### Kafka (retention)
Giả định: retention mặc định **7 ngày** (`retention.ms=604800000`, đã kiểm tra trên topic), không giới hạn theo dung lượng, không nén, event phát theo thời gian thực (1 tuần dữ liệu trong 1 tuần). Khi đó Kafka giữ tối đa một tuần, **không tăng theo số năm**:

`6.065.914 x 429,4 byte = 2,60 GB (R=1); 7,81 GB (R=3)`

Nếu phát lại dồn cả 27 tuần trong vài giờ (tải thử), Kafka giữ tất cả: khoảng **70 GB** (R=1). Cần kiểm tra ổ đĩa trước khi làm.

### Elasticsearch (cận trên)
Giả định: cửa sổ trượt 15 phút, bước 1 phút (`stream_processor.py:122`); mỗi ga trong 437 ga có đúng một document mỗi phút (không trùng), 107,0 byte/document, giữ mãi.

`437 x 1440 x 365,25 = 229,8 triệu document/năm`

| | 1 năm | 3 năm | 5 năm |
|---|---:|---:|---:|
| Không replica | 24,6 GB | 73,8 GB | 123,0 GB |
| 3 bản | 73,8 GB | 221,4 GB | 369,0 GB |

Đây là cận trên thô: ước lượng kích thước document từ một mẫu nhỏ có trùng lặp. Nên đặt chính sách xoá index theo thời gian (ILM).

## 5. Bảng tóm tắt (cho slide)

| Dung lượng, 1 bản sao | 27 tuần | 1 năm | 5 năm |
|---|---:|---:|---:|
| Dữ liệu thật: raw + Parquet | 717 MB (đo) | 1,4 GB | 6,9 GB |
| Event mô phỏng: Parquet trên HDFS | - | 13 GB | 65 GB |
| Kafka, giữ 7 ngày (mô phỏng) | - | 2,6 GB | 2,6 GB |
| Elasticsearch, cận trên (mô phỏng) | - | 25 GB | 123 GB |

Parquet nhỏ hơn raw khoảng 96,7% (có lọc dòng và đổi cột). Với 3 bản sao: nhân 3.
