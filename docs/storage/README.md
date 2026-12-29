# Hạ tầng Docker, HDFS và Spark SQL

Hướng dẫn chạy từ một clone mới, demo và xử lý sự cố. Tài liệu liên quan: [storage_estimate.md](storage_estimate.md), [query_results/README.md](query_results/README.md), [blockers.md](blockers.md).

## 1. Yêu cầu

- Windows 10/11, Docker Desktop (WSL 2), Windows PowerShell 5.1, Git.
- Python 3 trên máy host (chỉ dùng thư viện chuẩn) cho bước `compare` và kiểm tra độc lập.
- Tải khoảng 2,36 GB image ở lần đầu.
- Dữ liệu nằm sẵn trong repo (`data/`), không cần tải thêm.
- Ổ đĩa: image, cộng vài GB cho volume HDFS và Kafka.

### RAM
Đo trên máy 15,8 GB RAM, Docker VM 7,65 GB. Đỉnh từng container (không nhất thiết cùng lúc):

| Container | Đỉnh |
|---|---:|
| datanode | 1,8-2,6 GB |
| spark-worker | 2,1-2,5 GB |
| elasticsearch | 1,6 GB |
| spark-master (gồm driver) | 1,35 GB |
| kibana | 1,0 GB |
| namenode | 0,4-1,15 GB |
| kafka | 0,5 GB |
| zookeeper | 0,1 GB |

Tổng các đỉnh vượt 7,65 GB, nên **không chạy pipeline HDFS cùng lúc với Elasticsearch và Kibana**. Khi chạy, RAM trống của máy có lúc chỉ còn 0,4-1,6 GB; đóng bớt ứng dụng trước.

## 2. Chạy từ một clone mới

```powershell
git clone https://github.com/hoangthcslt/Project_IT4931_BigData.git
cd Project_IT4931_BigData
git checkout feat/hdfs-sparksql      # bỏ dòng này sau khi branch đã merge
docker compose pull zookeeper kafka namenode datanode elasticsearch kibana

powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Groups kafka,hdfs,spark
powershell -ExecutionPolicy Bypass -File .\scripts\hdfs_pipeline.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\run_queries.ps1
```

| Bước | Thời gian | Nguồn |
|---|---|---|
| Kéo image | tuỳ mạng (2,36 GB) | chưa đo |
| Build image `mta-spark:3.4.0` (tự chạy ở `start_stack`) | tuỳ mạng | chưa đo |
| `start_stack` (image đã có) | khoảng 1 phút; NameNode lâu nhất (40 giây) | đo, Task 1 |
| `hdfs_pipeline`: replication + raw | 10 giây | đo trên dữ liệu đã có; lần đầu phải chép 694 MB nên lâu hơn |
| `hdfs_pipeline`: curated (job làm sạch 38 phút, compact 5 phút) | 45 phút | đo |
| `hdfs_pipeline`: compare | 34 giây | đo |
| `hdfs_pipeline`: stream | 2,5 phút | đo |
| **`hdfs_pipeline` tổng** | **48 phút** | đo (`evidence/task4/timings.csv`) |
| `run_queries` | vài phút | chưa đo chính xác |

Ghi chú:
- Quy trình **từ volume trống chưa được chạy trọn một lượt**. Lần chạy đầy đủ ở Task 4 dùng volume đã có dữ liệu. Clone mới được kiểm tra riêng: test host pass và image build được (có dùng cache).
- Sau khi sửa `docker/spark/`, chạy `start_stack.ps1 -Build`.
- Mọi script trả exit code khác 0 khi kiểm tra thất bại.
- Dừng và giữ dữ liệu: `docker compose stop`. **Không dùng `down -v`** (xoá volume HDFS và Elasticsearch).

### Smoke test luồng realtime (tuỳ chọn)
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\smoke_test.ps1 -ResetIndices
```
`-ResetIndices` xoá hai index `mta-realtime-flow`, `mta-congestion-alerts`. Script ghi mặc định vào `docs\storage\evidence`; dùng `-EvidenceDir` để không ghi đè bản đã lưu.

## 3. Lưu trữ trên HDFS

| `-Stage` | Việc làm |
|---|---|
| `replication` | đặt mọi file HDFS về 1 bản sao và kiểm tra bằng `fsck` |
| `raw` | nạp 27 file TXT vào `/mta/raw/`, so số file và số byte với bản local |
| `curated` | chạy `clean_turnstile.py --engine spark` 1 lần, compact vào `/mta/curated/turnstile/` |
| `compare` | giải thích chênh lệch giữa Spark job và engine local |
| `stream` | Kafka -> `/mta/stream/raw/`, thử dừng êm và `kill -9` driver, kiểm tra offset |

- `-CheckDeterminism` chạy job làm sạch thêm 2 lần và so sánh (thêm hơn 1 giờ). `-Resume` giữ các lần chạy đã xong.
- Chạy lại trên dữ liệu đã có là an toàn: raw bỏ qua file đã đúng kích thước, curated được ghi đè, stream chạy tiếp từ checkpoint.
- Sau khi chạy, `/mta/curated/turnstile_job_run1/` (32.691 file, 246 MB) là output tạm. Xoá: `docker compose exec -T namenode hdfs dfs -rm -r -skipTrash /mta/curated/turnstile_job_run1`.
- Kết quả ghi vào `%TEMP%\mta-task2`; đổi bằng `-EvidenceDir`.
- Mỗi lần chạy stage `stream` gửi thêm 120.000 event mô phỏng vào Kafka (`-Events` để đổi; topic trống thì gửi thêm 60.000).

| Path | Nội dung |
|---|---|
| `/mta/raw/` | 27 file TXT gốc |
| `/mta/curated/turnstile/` | Parquet Snappy, partition theo `year_month` |
| `/mta/stream/raw/` | event thô từ Kafka, có `topic`, `partition`, `offset` |
| `/mta/stream/checkpoint/` | checkpoint của Structured Streaming |
| `/mta/reference/` | hai file CSV tham chiếu cho Spark SQL |

**Replication = 1** vì chỉ có một DataNode: `docker/spark/conf/hdfs-site.xml`; checkpoint và `_spark_metadata` cần thêm `spark-defaults.conf` (`FileSystemBasedCheckpointFileManager`).

**Đọc output stream:** chỉ đọc thư mục gốc bằng Spark (`spark.read.parquet("hdfs://namenode:9000/mta/stream/raw")`). Đọc bằng glob `part-*` sẽ thấy cả file dở dang của batch bị kill và bị lỗi.

## 4. Spark SQL

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\run_queries.ps1      # 5 query, EXPLAIN, test, kiểm tra độc lập
powershell -ExecutionPolicy Bypass -File .\scripts\demo_query.ps1 2     # demo một query (1-5)
```

- External table: `turnstile` (partition `year_month`), `nyct_performance` (ISO-8859-1), `station_reference`.
- SQL ở `src/query/*.sql`, kết quả CSV ở `query_results/`.
- Partition pruning (tháng 3/2016): lọc `year_month` thì đọc 2/8 file, 7,4 MB thay vì 23,0 MB.

## 5. Runbook demo 5 phút

| Phút | Làm gì | Nói gì |
|---|---|---|
| 0:00-1:00 | http://localhost:9870 -> Utilities -> Browse: `/mta/raw`, `/mta/curated/turnstile` | 694 MB TXT -> 23 MB Parquet, partition theo tháng |
| 1:00-1:30 | http://localhost:8080 | cụm Spark standalone, 1 worker |
| 1:30-2:30 | `scripts\demo_query.ps1 2` | SQL, bảng top 10, thời gian chạy |
| 2:30-3:00 | `scripts\demo_query.ps1 5` | ngày bất thường theo median/MAD; nguyên nhân chưa kiểm chứng |
| 3:00-3:30 | mở `evidence/task4/queries/explain_pruning.txt` | `PartitionFilters`, 8 file -> 2 file |
| 3:30-4:30 | lệnh `verify_stream` bên dưới | mọi offset đúng một lần, đã thử `kill -9` |
| 4:30-5:00 | bảng tóm tắt trong `storage_estimate.md` | dự báo 1 và 5 năm |

```powershell
docker compose exec -T -w /opt/project spark-master /opt/spark/bin/spark-submit --master local[2] src/storage/verify_stream.py
```
Spark in nhiều log ra màn hình; thêm `2>$null` để chỉ thấy kết quả.

## 6. Checklist trước demo

- [ ] Đóng ứng dụng nặng; còn ít nhất 3 GB RAM trống.
- [ ] `docker compose stop elasticsearch kibana` (trừ khi demo Kibana).
- [ ] `start_stack.ps1 -Groups kafka,hdfs,spark` báo sẵn sàng.
- [ ] Chạy `demo_query.ps1 2` một lần để làm nóng (đo: 68 giây khi HDFS/Spark đang tắt, 17 giây khi đang chạy; chưa đo từ lúc khởi động lại máy).
- [ ] Chạy `verify_stream` một lần; phải thấy `"exactly_once": true`.
- [ ] Kafka giữ dữ liệu 7 ngày. Sau đó `verify_stream` không còn đối chiếu được các dòng cũ (báo ở `older_than_kafka_retention`). Nên chạy `hdfs_pipeline.ps1 -Stage stream` trong vòng 7 ngày trước demo.
- [ ] Mở sẵn các tab trình duyệt và file evidence.

## 7. Ảnh cần chụp cho báo cáo

1. HDFS UI (9870): trang Overview và thư mục `/mta/curated/turnstile` với các `year_month=`.
2. Spark UI (8080): worker và danh sách Completed Applications.
3. Kết quả query: màn hình `demo_query.ps1 1` và `2`, đoạn `PartitionFilters` trong EXPLAIN.
4. Kibana (5601): cần `start_stack.ps1 -Groups search` và chạy smoke test trước. Dashboard của nhóm **chưa import được** (B3), nên chụp Discover trên index `mta-realtime-flow` hoặc dựng visualization trong Kibana.

## 8. Xử lý sự cố

| Hiện tượng | Cách xử lý |
|---|---|
| `Less than ... GB free` | đóng ứng dụng, hoặc dùng `-Groups` ít hơn |
| Xung đột tên container `mta-*` | đang có stack từ thư mục khác: vào đó chạy `docker compose stop` rồi `docker compose rm` (không thêm `-v`) |
| `spark-worker` không tìm thấy image | `start_stack.ps1 -Build` |
| `checkpoint is at offset ... but Kafka ends at` | topic đã bị tạo lại (ví dụ sau `down`): `hdfs_pipeline.ps1 -Stage stream -ResetStream` (xoá `/mta/stream`) |
| Stream lỗi `failOnDataLoss` | offset chưa đọc đã quá retention: như trên |
| `a stream_to_hdfs driver is already running` | `docker compose exec -T namenode hdfs dfs -touchz /mta/stream/_control/stop`, đợi driver thoát |
| Query báo không thấy path | chạy `hdfs_pipeline.ps1` trước |
| Cảnh báo `version is obsolete` | vô hại (dòng `version` trong `docker-compose.yml`) |
| Cổng 8080/9000/9200 bận | tắt chương trình đang chiếm cổng |

## Địa chỉ

| Service | Từ host | Trong mạng Docker |
|---|---|---|
| Spark master / worker UI | localhost:8080 / 8081 | `spark://spark-master:7077` |
| HDFS NameNode | localhost:9870 | `hdfs://namenode:9000` |
| Kafka | localhost:9092 | `kafka:29092` |
| Elasticsearch / Kibana | localhost:9200 / 5601 | `http://elasticsearch:9200` |

Code được mount read-only tại `/opt/project/`.
