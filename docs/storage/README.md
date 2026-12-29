# Hạ tầng Docker, HDFS và Spark SQL

Tài liệu được viết dần theo từng task. Hiện có: **Task 1 (hạ tầng)**, **Task 2 (lưu trữ HDFS)** và **Task 3 (Spark SQL)**.

## Yêu cầu
- Windows 10/11, Docker Desktop, Windows PowerShell 5.1.
- Lần đầu tải khoảng 2,36 GB image. Docker VM nên có ít nhất 7 GB RAM để chạy đủ 8 service.

## Chạy từ một clone mới

```powershell
docker compose pull zookeeper kafka namenode datanode elasticsearch kibana
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\smoke_test.ps1 -ResetIndices
```

- Lần chạy đầu, Compose tự build image `mta-spark:3.4.0` từ `docker/spark/Dockerfile`. Sau khi sửa Dockerfile, thêm `-Build`.
- Máy ít RAM: `-Groups kafka,hdfs,spark` chỉ chạy các service cần dùng.
- Dừng (giữ dữ liệu): `docker compose stop`. Không dùng `down -v`.
- Cả hai script trả exit code khác 0 khi kiểm tra thất bại.
- `-ResetIndices` xoá hai index `mta-realtime-flow`, `mta-congestion-alerts` trước khi test.

## Lưu trữ trên HDFS (Task 2)

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Groups kafka,hdfs,spark
powershell -ExecutionPolicy Bypass -File .\scripts\hdfs_pipeline.ps1
```

| `-Stage` | Việc làm |
|---|---|
| `replication` | đặt mọi file HDFS về 1 bản sao và kiểm tra bằng `fsck` |
| `raw` | nạp 27 file TXT vào `/mta/raw/`, so số file và số byte với bản local |
| `curated` | chạy `clean_turnstile.py --engine spark` 1 lần, compact vào `/mta/curated/turnstile/` |
| `compare` | giải thích chênh lệch giữa Spark job và engine local (chạy trên host) |
| `stream` | Kafka -> `/mta/stream/raw/`, thử dừng êm và `kill -9` driver, kiểm tra offset |

- Trên máy 16 GB, mỗi lần chạy job làm sạch mất khoảng 36 phút vì job gốc ghi hơn 30 nghìn file nhỏ. `-CheckDeterminism` chạy thêm 2 lần và so sánh (hơn 1 giờ). `-Resume` giữ các lần chạy đã xong.
- Kết quả ghi vào `%TEMP%\mta-task2`. Đổi bằng `-EvidenceDir`; bản đã lưu nằm ở `docs/storage/evidence/task2/`.
- Mỗi lần chạy stage `stream` gửi thêm 120.000 event vào Kafka (`-Events` để đổi). `-ResetStream` xoá `/mta/stream` để bắt đầu lại từ offset đầu.
- Kafka không có volume đặt tên: sau `docker compose down` topic bị mất, checkpoint cũ sẽ trỏ tới offset không còn và job dừng với lỗi (`failOnDataLoss=true`). Khi đó dùng `-ResetStream`.

### Bố cục HDFS
| Path | Nội dung |
|---|---|
| `/mta/raw/` | 27 file TXT gốc |
| `/mta/curated/turnstile/` | Parquet Snappy, partition theo `year_month` |
| `/mta/curated/turnstile_job_run1/` | output nguyên bản của job (partition `year_month`, `station_id`) |
| `/mta/stream/raw/` | event thô từ Kafka, có `topic`, `partition`, `offset` |
| `/mta/stream/checkpoint/` | checkpoint của Structured Streaming |

### Replication = 1
Cụm chỉ có một DataNode. `docker/spark/conf/hdfs-site.xml` đặt `dfs.replication=1` cho client Spark. Riêng cấu hình này chưa đủ: checkpoint và `_spark_metadata` vẫn được tạo với 3 bản sao, nên `spark-defaults.conf` chuyển sang `FileSystemBasedCheckpointFileManager`. Service HDFS không bị sửa; file do công cụ khác ghi vẫn có thể nhận mặc định 3.

### Đọc output của stream
Chỉ đọc **thư mục gốc** bằng Spark: `spark.read.parquet("hdfs://namenode:9000/mta/stream/raw")`. Spark khi đó theo `_spark_metadata`. Đọc bằng glob (`.../part-*.parquet`) sẽ thấy cả file của batch bị kill: trong lần thử, đó là một file 4 byte và lệnh đọc bị lỗi. Công cụ không đọc `_spark_metadata` có cùng vấn đề.

## Truy vấn Spark SQL (Task 3)

Cần đã có `/mta/curated/turnstile` (Task 2).

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\run_queries.ps1      # cả 5 query, EXPLAIN, test, kiểm tra độc lập
powershell -ExecutionPolicy Bypass -File .\scripts\demo_query.ps1 2     # demo một query (1-5)
```

- `demo_query.ps1` tự khởi động HDFS và Spark nếu chưa chạy. Đo trên máy này: 68 giây khi các container HDFS/Spark đang tắt (Docker Desktop đã mở, image đã có), 17 giây khi đang chạy.
- External table: `turnstile` (partition `year_month`), `nyct_performance` (ISO-8859-1), `station_reference`. Hai file CSV tham chiếu được chép vào `/mta/reference/` khi chạy lần đầu.
- SQL nằm ở `src/query/*.sql`, kết quả ở `docs/storage/query_results/`.
- Partition pruning (tháng 3/2016): lọc thêm `year_month` thì đọc 2/8 file, 7,4 MB thay vì 23,0 MB tổng kích thước file; task đọc 2,7 MB thay vì 8,5 MB; kết quả giống nhau. Chi tiết: `evidence/task3/explain_pruning.txt`.

## Giao diện web
| Service | URL |
|---|---|
| Spark master | http://localhost:8080 |
| Spark worker | http://localhost:8081 |
| HDFS NameNode | http://localhost:9870 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |

## Địa chỉ bên trong mạng Docker
Kafka `kafka:29092`, HDFS `hdfs://namenode:9000`, Elasticsearch `http://elasticsearch:9200`.
Code được mount read-only tại `/opt/project/`.

## Giới hạn đã biết
Xem `blockers.md`. Đáng chú ý nhất: phần lớn event bị drop do thứ tự gửi (B1), và dashboard Kibana chưa import được (B3).
