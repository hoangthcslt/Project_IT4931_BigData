# Hạ tầng Docker, HDFS và Spark SQL

Tài liệu được viết dần theo từng task. Hiện có: **Task 1 (hạ tầng)**.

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
