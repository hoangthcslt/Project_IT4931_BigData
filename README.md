# 🚇 NYC Transit Real-Time Passenger Flow & Overcrowding Analytics System

> **Hệ thống phân tích lưu lượng hành khách và cảnh báo quá tải nhà ga thời gian thực cho mạng lưới giao thông công cộng New York dựa trên kiến trúc Lambda**
> 
> *Đồ án môn học: Lưu trữ và Xử lý Dữ liệu lớn (Big Data Storage & Processing - IT4931)*  
> *Trường Công nghệ Thông tin & Truyền thông (SoICT) - Đại học Bách khoa Hà Nội (HUST)*

---

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.3.0-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.4.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Hadoop HDFS](https://img.shields.io/badge/Hadoop_HDFS-3.x-66CCFF?logo=apachehadoop&logoColor=black)](https://hadoop.apache.org/)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-7.17.0-005571?logo=elasticsearch&logoColor=white)](https://www.elastic.co/)
[![Kibana](https://img.shields.io/badge/Kibana-7.17.0-005571?logo=kibana&logoColor=white)](https://www.elastic.co/kibana)
[![Docker](https://img.shields.io/badge/Docker_Compose-Containerized-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

> [!TIP]
> ### 🌐 Trải nghiệm trực tiếp Interactive Live Web Dashboard (Online — Không cần cài đặt hay chạy Docker)
>
> [![Live Dashboard Tiếng Việt](https://img.shields.io/badge/Live_Dashboard-🇻🇳_Tiếng_Việt-10b981?style=for-the-badge)](https://raw.githack.com/hoangthcslt/Project_IT4931_BigData/main/docs/live_dashboard_vi.html)
> [![Live Dashboard English](https://img.shields.io/badge/Live_Dashboard-🇬🇧_English-0284c7?style=for-the-badge)](https://raw.githack.com/hoangthcslt/Project_IT4931_BigData/main/docs/live_dashboard.html)
>
> * **Bản Tiếng Việt (Mặc định, kèm nút `📖 Hướng dẫn thuyết trình` & đổi `🇬🇧 English`):** **[Mở trực tiếp qua GitHack CDN](https://raw.githack.com/hoangthcslt/Project_IT4931_BigData/main/docs/live_dashboard_vi.html)** · **[Link dự phòng (HTMLPreview)](https://htmlpreview.github.io/?https://github.com/hoangthcslt/Project_IT4931_BigData/blob/main/docs/live_dashboard_vi.html)**
> * **Bản Tiếng Anh (Mặc định, kèm nút đổi `🇻🇳 Tiếng Việt`):** **[Mở trực tiếp qua GitHack CDN](https://raw.githack.com/hoangthcslt/Project_IT4931_BigData/main/docs/live_dashboard.html)** · **[Link dự phòng (HTMLPreview)](https://htmlpreview.github.io/?https://github.com/hoangthcslt/Project_IT4931_BigData/blob/main/docs/live_dashboard.html)**
> * *Tính năng: Bản đồ nhiệt 440 ga + 42 đường ray màu chuẩn MTA (nền Esri/OSM miễn phí không cần API key), 6 thẻ KPI gồm HDFS/Spark SQL, Bảng Điều phối Khẩn cấp Z-Score > 3.0, Sóng 24h K-Means & Top 10 Áp lực Cung–Cầu GTFS.*

---

## 📌 1. Giới thiệu dự án (Overview)

Mạng lưới tàu điện ngầm New York City Subway là một trong những hệ thống giao thông công cộng quy mô và bận rộn nhất thế giới với gần 500 nhà ga và hàng triệu lượt hành khách mỗi ngày. Việc quản lý lưu lượng, điều phối tàu và cảnh báo sớm ùn tắc cục bộ tại sân ga là bài toán sống còn đối với an toàn đô thị.

Dự án này xây dựng một **hệ sinh thái xử lý Big Data khép kín theo kiến trúc Lambda (Lambda Architecture)** nhằm giải quyết 2 bài toán song song:
1. **Speed Layer (Xử lý thời gian thực):** Tiếp nhận luồng dữ liệu quẹt thẻ thông lượng cao (2.000 – 5.000 sự kiện/giây), duy trì cửa sổ trượt (Sliding Window 15 phút), phát hiện dị thường quá tải dựa trên Z-Score và phát tín hiệu cảnh báo khẩn cấp (`CRITICAL_OVERCROWDING_ALERT`) với độ trễ dưới 3 giây.
2. **Batch Layer (Xử lý theo lô & Học máy phân tán):** Lưu trữ phân tán nhiều tháng dữ liệu cảm biến trên **HDFS/Parquet**, giải quyết các sai số công tơ mét, chuẩn hóa thực thể trạm (Entity Resolution), phân cụm đặc trưng hành vi nhà ga bằng **Spark MLlib K-Means** và phân tích định lượng tương quan giữa quá tải hành khách với chỉ số chậm tàu **MTA Subway Wait Assessment**.

---

## 🏗️ 2. Kiến trúc hệ thống (Lambda Architecture)

Hệ thống được thiết kế theo chuẩn **Lambda Architecture** với sự phân tách rõ rệt giữa xử lý luồng tốc độ cao và xử lý lô khối lượng lớn:

```
                          [Dữ liệu thô Turnstile Logs]
                                      │
                                      ▼
                        [Python Event Simulator]
             (Micro-event Flow Interpolation: 2.000 - 5.000 msg/s)
                                      │
                                      ▼
                         [Apache Kafka Broker]
                      Topic: mta-turnstile-stream
                                      │
        ┌─────────────────────────────┴─────────────────────────────┐
        │ (Micro-batch / Raw Dump)                                  │ (Real-time Stream)
        ▼                                                           ▼
┌────────────────────────────────────────┐       ┌────────────────────────────────────────┐
│              BATCH LAYER               │       │              SPEED LAYER               │
│ • Storage: Hadoop HDFS (Parquet Snappy)│       │ • Engine: Spark Structured Streaming   │
│ • Partition: year_month (8 files, 23MB)│       │ • Window: 15 phút, trượt 1 phút        │
│ • Engine: Apache Spark Batch & SQL     │       │ • Logic:                               │
│ • Logic:                               │       │   - Luồng sắp xếp đơn điệu (min-heap)  │
│   - Xử lý reset/lùi bộ đếm & RECOVR AUD│       │   - Tính Flow Rate tức thời            │
│   - Entity Resolution (100%) + GTFS    │       │   - Z-Score Anomaly vs Baseline        │
│   - 5 Query Spark SQL + Pruning (2/8)  │       │   - Kích hoạt Overcrowding Alert       │
│   - Đối chiếu Ridership MTA (99.54%)   │       └────────────────────────────────────────┘
│   - Pure Behavioral K-Means (Sil=0.67) │                                  │
│   - GTFS Supply & Pressure (Pax/Train) │                                  │ (Alerts & Real-time Views)
│   - Tương quan Subway Wait Assessment  │                                  │
└────────────────────────────────────────┘                                  │
        │ (Batch Baseline Views: Mean & Std)                                │
        └───────────────────────────────┬───────────────────────────────────┘
                                        ▼
                        ┌────────────────────────────────┐
                        │         SERVING LAYER          │
                        │ • Elasticsearch Cluster        │
                        │ • Geo-Point Indexing (Lat/Lon) │
                        └────────────────────────────────┘
                                        │
                                        ▼
                        ┌────────────────────────────────┐
                        │    PRESENTATION LAYER (UI)     │
                        │ • Interactive Live Web Heatmap │
                        │   (42 MTA Rail Lines + Alerts) │
                        │ • Kibana 4-Panel Dashboard     │
                        └────────────────────────────────┘
```

---

## 📊 3. Dữ liệu nguồn & Khảo sát thực nghiệm (Data Profile)

Dữ liệu được trích xuất từ cổng thông tin của **Metropolitan Transportation Authority (MTA)** và **NYC Open Data**, được đặt trong thư mục `data/archive/`:

```
data/archive/
├── MTA_StationLocations.csv         # Danh mục chuẩn 493 ga metro NYC (Station ID, Complex ID, Coordinates)
├── TurnstileData/
│   └── turnstile_*.txt              # 27 tệp chuỗi thời gian 6 tháng (160102 -> 160702, 693,6 MB / 661,5 MiB trên Windows, 5.25M dòng)
├── NYC_TransitSubway/               # 9 tệp GTFS chuẩn (routes, trips, stops, stop_times, shapes...)
└── NYC_TransitPerformance/          # 14 tệp KPI (MTA_Performance_Agencies.csv, NYCT.csv, Metadata...)
```

### Kết quả khảo sát thực nghiệm Full-Scale (Empirical Discovery):
* **Turnstile Logs:** Tổng cộng **5.254.533 bản ghi sự kiện** (**693,6 MB** / 661,5 MiB trên Windows checkout) qua 27 tệp tuần (H1 2016) từ 4.567 turnstile vật lý; cảm biến chốt số lũy kế theo chu kỳ **~4 giờ/lần**.
* **MTA Station Locations & GTFS Schedules:** 493 nhà ga metro thuộc 5 quận (**440 ga hoạt động**, **421 tổ hợp liên thông `Complex ID`**), **501 ga cha** (`location_type=1`), **554.717 dòng `stop_times.txt`**, **20.622 chuyến tàu** và **42 tuyến đường ray màu chuẩn MTA** (`shapes.txt` + `routes.txt`).
* **Ground Truth Performance (CSV & XML):** Bảng KPI chứa 13.862 dòng (5 cơ quan MTA, trong đó `NYC Transit` có 8.451 dòng và 84 nhóm chỉ số XML) gồm **`Subway Wait Assessment`**, **`OTP (Terminal)`** cho 21 tuyến tàu và **`Total Ridership - Subways`** năm 2016 để đối chiếu chéo dữ liệu làm sạch.

---

## ⚡ 4. Thách thức kỹ thuật cốt lõi & Giải pháp xử lý

| Thách thức kỹ thuật | Bản chất dữ liệu phát hiện | Giải pháp thực thi & Kết quả thật |
| :--- | :--- | :--- |
| **1. Tràn, Quay ngược bộ đếm & `RECOVR AUD`** | Phát hiện **51.315 lỗi âm** (~1.900/tuần do reset bộ đếm), **700 xung ảo** (>7.200 lượt/giờ) và **556 nhiễu kiểm toán `RECOVR AUD`** (trong 26.121 bản ghi). | Gom nhóm theo `(C/A, UNIT, SCP, STATION)`, dùng `lag()` window function lọc $\Delta < 0$, $\Delta > 7.200 \times \Delta t_{hours}$ và đồng bộ khử trùng lặp `RECOVR AUD` giữa Spark và Local (`4.883.240` khoảng hợp lệ). Đối chiếu tổng `ENTRIES` sạch với `Total Ridership` chính thức của MTA đạt **`99.54%` (`MAPE = 0.46%`)** (Spark SQL theo điểm giữa: `99.58%`). |
| **2. Lệch chuẩn định danh trạm (Entity Resolution)** | Khớp chuỗi thô giữa Turnstile (`GRD CNTRL-42 ST`) và bảng tọa độ (`Grand Central - 42 St`) là **0%**; lẫn **314.371 dòng** của hệ thống PATH/RIT. | Chuẩn hóa Regex + Crosswalk Dictionary theo `(STATION, DIVISION)` + đối sánh tuyến & `stops.txt` (`location_type=1`), lọc sạch trạm PATH/RIT, đạt tỷ lệ khớp **`100.0%` (459/459 tổ hợp ga MTA → 440 ga / 421 Complex ID)**. |
| **3. Chu kỳ 4 giờ vs Streaming tức thời** | Dữ liệu gốc chốt số 4 giờ/lần và xếp theo từng cửa xoay (dễ gây ngược thời gian làm watermark Spark drop sự kiện). | Xây dựng **Flow Interpolator** dùng **lazy k-way min-heap** phân rã $\Delta$ thành micro-events đơn điệu theo thời gian trên toàn mạng lưới (`0` sự kiện ngược thời gian), đạt **~4.978 – 31.886 events/s**. |
| **4. Bảng mã & Khoảng trắng Header** | `MTA_Performance_Agencies.csv` mã hóa `ISO-8859-1` (chứa ký tự `0xA0` gây lỗi UTF-8); cột `EXITS` trong turnstile thừa >60 khoảng trắng. | Đọc tường minh với `encoding="iso-8859-1"` (và phân tích XML `Performance_NYCT.xml`); tự động strip whitespace toàn bộ header. |
| **5. Cân bằng Lambda & Đánh giá thật (No Synthetic)** | Speed Layer cần phản hồi `< 3s`, ghi idempotent vào Elasticsearch (`_id`) và hạn chế báo động giả (False Alarm). | Batch Layer tính sẵn Baseline ($Mean, Std$); Speed Layer tính $Z = \frac{FlowRate - Mean}{Std}$ với độ trễ **`2.509s`** (80.000 micro-events, 21.558 cửa sổ), gán `_id` quyết định tránh trùng doc ES. Quét độ nhạy trên **494.000 quan sát thực tế** chứng minh $Z = 3.0$ đạt **Precision `97.18%`, F1-Score `87.37%`**. |

---

## 🛠️ 5. Công nghệ & Dịch vụ Docker (Tech Stack)

Hệ thống được đóng gói và vận hành qua Docker Compose:

| Dịch vụ | Image / Công nghệ | Cổng (Port) | Vai trò trong hệ thống |
| :--- | :--- | :---: | :--- |
| **Zookeeper** | `confluentinc/cp-zookeeper:7.3.0` | `2181` | Điều phối và duy trì trạng thái cụm Kafka |
| **Kafka Broker** | `confluentinc/cp-kafka:7.3.0` | `9092` | Tiếp nhận và phân phối luồng dữ liệu quẹt thẻ |
| **HDFS NameNode** | `bde2020/hadoop-namenode:2.0.0` | `9870`, `9000` | Quản lý metadata hệ thống file phân tán |
| **HDFS DataNode** | `bde2020/hadoop-datanode:2.0.0` | `9864` | Lưu trữ các khối dữ liệu Parquet |
| **Spark Master** | `mta-spark:3.4.0` (từ `apache/spark:3.4.0-python3`) | `8080`, `7077` | Quản lý tài nguyên cụm Spark (tích hợp sẵn JAR Kafka có kiểm tra SHA-1) |
| **Spark Worker** | `mta-spark:3.4.0` | `8081` | Thực thi Spark Batch, MLlib, Spark SQL và Structured Streaming |
| **Elasticsearch**| `docker.elastic.co/elasticsearch:7.17.0` | `9200` | Lưu trữ chỉ mục tìm kiếm và Geo-Point tọa độ trạm |
| **Kibana** | `docker.elastic.co/kibana:7.17.0` | `5601` | Trực quan hóa bản đồ nhiệt và dashboard giám sát |

---

## 📂 6. Cấu trúc mã nguồn (Project Directory Layout)

```
Project_IT4931_BigData/
├── .env
├── .gitignore
├── README.md
├── docker-compose.yml              # Cấu hình cụm dịch vụ phân tán (Zookeeper, Kafka, HDFS, Spark, ES, Kibana)
├── docker/spark/                   # Custom Spark 3.4.0 Dockerfile (nhúng sẵn Kafka JARs) & cấu hình HDFS/Spark
├── scripts/                        # Kịch bản vận hành Docker/HDFS/Spark SQL (start_stack, hdfs_pipeline, run_queries, demo_query, smoke_test)
├── run_pipeline.ps1                # Script 1-chạm chạy Pipeline cục bộ, Pytest và mở Interactive Live Dashboard
├── requirements.txt                # Danh sách thư viện (chỉ cần khi cài mới hoàn toàn)
├── data/
│   ├── archive/                    # Tập dữ liệu nguồn (Turnstile 27 tuần, MTA Locations, GTFS, Performance)
│   └── processed/                  # Kết quả thực nghiệm Full-Scale 5.25M dòng (Baseline, K-Means, Alerts, Correlation)
├── docs/
│   ├── report.tex                  # Báo cáo tổng kết đồ án LaTeX chuẩn SoICT-HUST (nhúng 5 biểu đồ, sẵn sàng cho Overleaf)
│   ├── overview.md                 # Tài liệu đặc tả kỹ thuật và kiến trúc chi tiết của dự án
│   ├── project_status.md           # Tóm tắt hiện trạng & Handoff Guide cho thành viên / AI Agent
│   ├── live_dashboard.html         # Interactive Live Web Dashboard (Bản Tiếng Anh, nút đổi VI/EN, Esri/OSM không cần API key)
│   ├── live_dashboard_vi.html      # Interactive Live Web Dashboard (Bản mặc định Tiếng Việt + Hướng dẫn thuyết trình)
│   ├── kibana_dashboard.ndjson     # Cấu hình Saved Objects Kibana 7.17 (3 index-pattern, 1 map, 3 vis, 1 dashboard)
│   ├── storage/                    # Hướng dẫn HDFS/Spark SQL, ước lượng dung lượng 1-5 năm, CSV kết quả Q1-Q5 & evidence logs
│   └── figures/                    # Bộ 5 biểu đồ báo cáo độ phân giải cao (1600x1000 PNG - 100% Real Data)
├── src/
│   ├── ingestion/
│   │   ├── kafka_producer.py       # Event Simulator phát luồng vào Kafka topic
│   │   └── flow_interpolator.py    # Thuật toán lazy k-way min-heap phân rã 4h thành micro-events đơn điệu
│   ├── batch/
│   │   ├── clean_turnstile.py      # Làm sạch công tơ mét, RECOVR AUD, Complex ID, Đối chiếu Ridership & F1 thật
│   │   ├── entity_resolution.py    # Module ánh xạ 100% tên trạm sang Station ID (440 ga) & GTFS stops (location_type=1)
│   │   ├── kmeans_clustering.py    # Pure Behavioral K-Means (Entries-Exits PCA, ZERO location bias, Sil=0.6720)
│   │   ├── gtfs_supply_analysis.py # Khai thác GTFS stop_times & shapes: Cung-Cầu (Pax/Train) & Đường ray màu MTA
│   │   └── correlation_analysis.py # Phân tích tương quan lưu lượng với MTA Wait Assessment & XML KPI
│   ├── storage/                    # Pipeline HDFS 3 vùng (load_raw, curated compact, stream_to_hdfs, kill_mid_batch, verify_stream, compare_engines)
│   ├── query/                      # Spark SQL external tables, views, 5 truy vấn phân tích (Q1-Q5), explain_pruning & verify_queries
│   ├── streaming/
│   │   ├── stream_processor.py     # Spark Structured Streaming đọc Kafka, sliding window 15m/1m, hỗ trợ --checkpoint-dir
│   │   └── anomaly_detector.py     # Thuật toán Z-Score phát hiện bất thường quá tải
│   └── serving/
│       ├── es_indexer.py           # Đồng bộ Batch Views & Real-time Alerts vào Elasticsearch (idempotent _id)
│       ├── dashboard_server.py     # Tạo Live Web Dashboard (42 đường ray MTA), Kibana NDJSON & chạy FastAPI Server (:8050)
│       └── generate_report_figures.py # Xuất 5 biểu đồ báo cáo từ kết quả Full-Scale 27 tuần
├── tests/
│   ├── test_lambda_pipeline.py     # Bộ 10 kiểm thử tự động Unit, Acceptance & Blocker Regression Tests
│   └── storage/                    # Bộ 12 kiểm thử Storage, Spark SQL & Smoke Analysis (8 host + 4 Spark container)
└── notebooks/
    └── exploratory_analysis.ipynb  # Khảo sát dữ liệu và trực quan hóa kết quả K-Means & Z-Score
```

---

## 🚀 7. Hướng dẫn cài đặt & Khởi chạy (Getting Started)

### 7.1. Yêu cầu môi trường
* **Hệ điều hành:** Linux, macOS hoặc Windows (WSL2 / Docker Desktop).
* **RAM:** Tối thiểu 8 GB (Khuyến nghị 16 GB để chạy toàn bộ cụm dịch vụ).
* **Phần mềm:** Docker >= 20.10, Docker Compose >= 2.0, Python 3.11+.

### 7.2. Khởi động hạ tầng phân tán
```bash
# 1. Khởi chạy toàn bộ cụm dịch vụ trong nền
docker compose up -d

# 2. Kiểm tra trạng thái hoạt động của các container
docker compose ps
```

### 7.3. Chạy nhanh không cần tạo `venv` nặng máy (Zero-Heavy-Dependency Mode)
Toàn bộ mã nguồn trong `src/` được thiết kế theo kiến trúc **Dual-Engine**: các thư viện nặng (như cụm Spark, Kafka, HDFS, Elasticsearch) đã được đóng gói trong Docker, còn chế độ chạy cục bộ (`--engine local` / `--engine auto`) sử dụng trực tiếp Python chuẩn sẵn có trên máy mà **không cần tạo thư mục `venv` nặng hàng GB**:

```powershell
# Chạy 1-chạm toàn bộ kiểm thử, cập nhật Dashboard và mở giao diện trực quan:
.\run_pipeline.ps1

# Hoặc chạy toàn bộ kiểm thử tự động trên host (18/18 PASSED: 10 Lambda + 8 Storage):
python -m pytest tests/ -v
```

### 7.4. Lưu trữ HDFS, Truy vấn Spark SQL & Smoke Test trên cụm Docker (Windows PowerShell)
Toàn bộ cụm Spark sử dụng custom image `mta-spark:3.4.0` (tự build từ `docker/spark/Dockerfile`, đã nhúng sẵn Kafka Structured Streaming JARs) và chạy `spark-submit` trực tiếp bên trong container `spark-master`:

```powershell
# Bước 1: Khởi chạy cụm Kafka + HDFS + Spark (tự build mta-spark:3.4.0 ở lần đầu)
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Groups kafka,hdfs,spark

# Bước 2: Chạy pipeline HDFS 3 vùng (raw TXT -> curated Parquet -> compare -> Kafka->HDFS + kill -9 test)
powershell -ExecutionPolicy Bypass -File .\scripts\hdfs_pipeline.ps1

# Bước 3: Chạy 5 truy vấn Spark SQL, kiểm chứng Partition Pruning (2/8 tệp) và đối chiếu Python độc lập
powershell -ExecutionPolicy Bypass -File .\scripts\run_queries.ps1

# Demo nhanh 1 truy vấn (1..5, ~17 giây khi warm):
powershell -ExecutionPolicy Bypass -File .\scripts\demo_query.ps1 2

# Smoke test luồng realtime (Kafka -> Spark Structured Streaming -> Elasticsearch -> Kibana):
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\smoke_test.ps1 -ResetIndices
```

Chi tiết hướng dẫn từ clone mới, mức tiêu thụ RAM từng container, runbook demo 5 phút và ước lượng dung lượng 1–5 năm xem tại [docs/storage/README.md](docs/storage/README.md) và [docs/storage/storage_estimate.md](docs/storage/storage_estimate.md).

### 7.5. Truy cập Dashboard & Công cụ quản trị

| Phiên bản Live Dashboard Online | Link chính (GitHack CDN) | Link dự phòng (HTMLPreview) | Tệp trong Repo |
| :--- | :---: | :---: | :--- |
| **🇻🇳 Bản Tiếng Việt** *(Mặc định VI, có nút đổi EN & Hướng dẫn thuyết trình)* | **[🚀 Mở Bản Tiếng Việt](https://raw.githack.com/hoangthcslt/Project_IT4931_BigData/main/docs/live_dashboard_vi.html)** | [HTMLPreview (VI)](https://htmlpreview.github.io/?https://github.com/hoangthcslt/Project_IT4931_BigData/blob/main/docs/live_dashboard_vi.html) | [`docs/live_dashboard_vi.html`](docs/live_dashboard_vi.html) |
| **🇬🇧 Bản Tiếng Anh** *(Mặc định EN, có nút đổi VI & Demo Guide)* | **[🚀 Open English Version](https://raw.githack.com/hoangthcslt/Project_IT4931_BigData/main/docs/live_dashboard.html)** | [HTMLPreview (EN)](https://htmlpreview.github.io/?https://github.com/hoangthcslt/Project_IT4931_BigData/blob/main/docs/live_dashboard.html) | [`docs/live_dashboard.html`](docs/live_dashboard.html) |

* **🖥️ Các cổng dịch vụ nội bộ (Chỉ dùng khi bạn tự bật cụm Docker hoặc FastAPI trên máy cá nhân):**
  * FastAPI Live Dashboard Server: `http://localhost:8050` *(khi chạy `python src/serving/dashboard_server.py --serve`)*
  * Kibana Dashboard: `http://localhost:5601` *(import tệp [`docs/kibana_dashboard.ndjson`](docs/kibana_dashboard.ndjson))*
  * Spark Master UI: `http://localhost:8080`
  * Hadoop HDFS NameNode: `http://localhost:9870`
  * Elasticsearch REST API: `http://localhost:9200`

---

## 📈 8. Kết quả thực nghiệm Full-Scale (27 Tuần - 5.254.533 Dòng + 554.717 GTFS Schedules)

![Pure Behavioral K-Means 24h Net Directional Wave](docs/figures/fig1_kmeans_24h_profiles.png)

![NYC Subway Geo Topology with Authentic MTA Rail Lines & Alerts](docs/figures/fig2_nyc_subway_geo_clusters.png)

![Wait Assessment Correlation](docs/figures/fig3_wait_assessment_correlation.png)

![Speed Layer Z-Score Alerts & Hygiene Funnel](docs/figures/fig4_speed_layer_zscore_alerts.png)

![GTFS Demand-to-Supply Pressure, Ridership Reconciliation & Z-Score F1 Sensitivity](docs/figures/fig5_gtfs_supply_reconciliation_f1.png)

---

## 🎯 9. Đối chiếu Tiêu chuẩn Nghiệm thu & Kết quả Đạt được (Target vs. Achieved)

| Hạng mục Nghiệm thu | Chỉ tiêu đặt ra (SLA) | Kết quả Thực nghiệm (Full-Scale 27 Tuần) | Trạng thái |
| :--- | :---: | :--- | :---: |
| **Thông lượng luồng (Throughput)** | $\ge 3.000\text{ events/s}$ | **`4.978` (Producer) – `31.886` (Processor) events/s** (luồng sắp xếp đơn điệu, `0` sự kiện ngược thời gian) | ✅ PASSED |
| **Độ trễ xử lý luồng (End-to-End Latency)** | $< 3.0\text{ giây}$ | **`2.509 giây`** (80.000 micro-events, 21.558 cửa sổ trượt 15 phút, 573 cảnh báo đỏ) | ✅ PASSED |
| **Dung lượng lưu trữ (HDFS Parquet)** | Giảm $> 60\%$ | **693,6 MB TXT → 23,0 MB Parquet (giảm 96,7%, gồm cả lọc dòng và đổi cột; nén cục bộ 91,88%)** | ✅ PASSED |
| **Lưu trữ HDFS chịu lỗi & Spark SQL** | Exactly-once & Pruning | **280.000/280.000 offset đúng 1 lần sau `kill -9`**; 5 query Spark SQL + **Partition Pruning (2/8 tệp, 7,4 MB)** | ✅ PASSED |
| **Entity Resolution & Spatial Join** | Khớp $> 98\%$ | **Khớp `100.0%` (459/459 → 440 ga / 421 Complex ID)** + 501 ga cha GTFS | ✅ PASSED |
| **Đối chiếu Tổng Ridership MTA (H1 2016)** | Kiểm chứng chéo | **Khớp `99.54%`** (`MAPE = 0.46%` theo giờ đọc; **`99.58%`** qua Spark SQL theo điểm giữa) | ✅ PASSED |
| **Phân cụm Hành vi K-Means (`Entries - Exits`)** | $\text{Silhouette} > 0.60$ | **`Silhouette = 0.6720`** (440 ga, $K=3$, ZERO location bias) | ✅ PASSED |
| **Phát hiện quá tải trên dữ liệu thật** | $\text{F1-Score} > 85\%$ | **`F1 = 87.37%`** (Prec `97.18%`, Rec `79.36%` trên 494.000 mẫu thật) | ✅ PASSED |
| **Tương quan Chất lượng Vận hành (2016)** | 21 tuyến Subway | **$r = -0.2276$ (`Wait Assessment`)**, $r = -0.1110$ (`OTP`) | ✅ PASSED |
| **Bộ Kiểm thử Tự động (`pytest`)** | 100% Pass | **`18/18 PASSED` trên host** (10 Lambda + 8 Storage) & **`12/12 PASSED` trong Spark container** | ✅ PASSED |

---

## 👥 Thành viên thực hiện (Nhóm 11 — IT4931)

* **Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh — Trường Công nghệ Thông tin & Truyền thông (SoICT), Đại học Bách khoa Hà Nội (HUST).
* **Nhóm sinh viên thực hiện:**
  * **Nguyễn Đình Hoàng** (`20235086`) — Nhóm trưởng, Kiến trúc Lambda, Batch Hygiene & Speed Layer Streaming
  * **Nguyễn Bá Hoàng** (`20230029`) — Thu thập dữ liệu, Entity Resolution & Kafka Flow Interpolator
  * **Phan Anh Đức** (`20235047`) — Hạ tầng Docker/HDFS, Spark SQL, Ước lượng dung lượng, K-Means & KPI
  * **Bế Đình Hoàng Long** (`20200354`) — Phân tích Cung–Cầu GTFS, Elasticsearch/Kibana Serving & Interactive Dashboard
