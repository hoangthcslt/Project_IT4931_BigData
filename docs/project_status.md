# ============================================================================
# PROJECT STATUS & AI CODING AGENT HANDOFF GUIDE
# NYC Transit Real-Time Passenger Flow & Overcrowding Analytics System (IT4931)
# ============================================================================

> **Dành cho thành viên nhóm & AI Coding Agents:**  
> Tài liệu này tóm tắt chính xác hiện trạng mã nguồn, dữ liệu, kết quả thực nghiệm đã chạy và danh sách công việc tiếp theo (Next Steps). Khi bắt đầu phiên làm việc mới với AI Agent, chỉ cần yêu cầu Agent đọc `docs/overview.md` và `docs/project_status.md`.

---

## 1. TỔNG QUAN HIỆN TRẠNG (WHERE WE ARE NOW)

Dự án đã hoàn thành **toàn bộ 4 giai đoạn kỹ thuật & tích hợp cụm thực tế**:
* **Giai đoạn 1:** Đặc tả kiến trúc Lambda & Khảo sát thực nghiệm dữ liệu nguồn.
* **Giai đoạn 2:** Xây dựng trọn vẹn Pipeline mã nguồn 4 tầng (`Ingestion`, `Batch`, `Speed`, `Serving`) với cơ chế **Dual-Engine (Zero-Heavy-Dependency)** không cần cài `venv` nặng máy.
* **Giai đoạn 3:** Triển khai thật trên cụm Docker (`feat/hdfs-sparksql`, đã merge vào `main`): custom image `mta-spark:3.4.0`, lưu trữ HDFS 3 vùng (693,6 MB TXT → 23,0 MB Parquet Snappy), luồng Kafka→HDFS chịu lỗi `kill -9` (280.000/280.000 offset), 5 truy vấn Spark SQL + Partition Pruning (2/8 tệp) và dự báo dung lượng 1–5 năm.
* **Giai đoạn 4:** Vá toàn bộ 9 blocker `B1`–`B9` phát hiện từ thực nghiệm cụm thật (`docs/storage/blockers.md`), tái sinh dữ liệu đầu ra (440 ga / 421 complex), 5 biểu đồ báo cáo (`docs/figures/*.png`), Interactive Live Web Dashboard (`docs/live_dashboard.html`), đồng bộ báo cáo LaTeX (`docs/report.tex`) và đạt **18/18 pytest PASSED trên host** (+4 test Spark SQL trong container = **22/22**).

### Trạng thái từng hạng mục:

| Hạng mục / Tầng kiến trúc | Tệp tin chính | Trạng thái | Kết quả kiểm chứng thực tế |
| :--- | :--- | :---: | :--- |
| **1. Hạ tầng Docker & Custom Spark** | `docker-compose.yml`, `docker/spark/Dockerfile`, `.env`, `scripts/start_stack.ps1` | **Hoàn thành (100%)** | Thay `bitnami/spark:3.4.0` bằng `mta-spark:3.4.0` (`apache/spark:3.4.0-python3`, nhúng sẵn Kafka JARs có SHA-1), giới hạn RAM hợp lý cho máy 16 GB. |
| **2. Dữ liệu nguồn (`data/archive/`)** | `TurnstileData/` (27 files, 693,6 MB), `MTA_StationLocations.csv`, `NYC_TransitSubway/`, `NYC_TransitPerformance/` | **Hoàn thành (100%)** | Lưu trực tiếp trên repo để mọi thành viên clone về chạy ngay. |
| **3. Entity Resolution & Spatial Join** | `src/batch/entity_resolution.py` | **Hoàn thành (100%)** | Ánh xạ **459/459 (100.00%)** tổ hợp trạm MTA Subway sang **440 ga / 421 Complex ID** (đã sửa 3 ga map sai `B9`: `380`, `368`, `284`), lọc sạch PATH/RIT. |
| **4. Batch Layer: Làm sạch, HDFS 3 vùng & Đối chiếu Ridership** | `src/batch/clean_turnstile.py`, `src/storage/*`, `scripts/hdfs_pipeline.ps1` | **Hoàn thành (100%)** | Quét 5.254.533 dòng: lọc 314.371 PATH/RIT, 556 `RECOVR AUD`, 51.315 lỗi âm, 700 xung ảo → **4.883.240 khoảng hợp lệ** (đồng bộ tuyệt đối Spark & Local, fix `B7`/`B8`). HDFS Parquet `year_month` gọn còn **8 tệp / 23,0 MB** (giảm **96,7%** so với 693,6 MB TXT). Đối chiếu Ridership MTA đạt **`99.54%` (`MAPE = 0.46%`)**. |
| **5. Spark SQL (5 Queries), Partition Pruning & Ước lượng dung lượng** | `src/query/*`, `scripts/run_queries.ps1`, `scripts/demo_query.ps1`, `docs/storage/` | **Hoàn thành (100%)** | 3 external table trên HDFS, 5 truy vấn H1 2016 (Q1: `99.58%`, Q2: Times Sq #1 164.407/ngày, Q3: cuối tuần 49%–53%, Q4: top quận, Q5: 10 ngày bất thường), **Partition Pruning 2/8 tệp (7,4 MB)**, dự báo dung lượng 1–5 năm. |
| **6. Pure Behavioral K-Means (`Entries - Exits` PCA)** | `src/batch/kmeans_clustering.py` | **Hoàn thành (100%)** | Phân cụm **440 nhà ga** thuần túy bằng sóng hướng ròng 6D + PCA(1D) (PC1 = 69,95% phương sai, ZERO location bias): CBD (100 ga), Commercial (110 ga), Residential (230 ga). Đạt **Silhouette = `0.6720`**. |
| **7. GTFS Schedule Supply & Đường ray màu MTA** | `src/batch/gtfs_supply_analysis.py` | **Hoàn thành (100%)** | Khai thác 554.717 dòng `stop_times.txt`, 20.622 chuyến tàu, 438 ga ghép Cung–Cầu (`Flushing - Main St` #3 toàn NYC: 183,6 khách/tàu) & 42 tuyến đường ray màu chuẩn MTA. |
| **8. Tương quan KPI Trễ tàu & XML Variety** | `src/batch/correlation_analysis.py` | **Hoàn thành (100%)** | Ghép nối 147 bản ghi tháng–tuyến trên 21 tuyến năm 2016 với `Subway Wait Assessment` ($r = -0.2276$) và `OTP Terminal` ($r = -0.1110$); xác thực 84 chỉ số XML. |
| **9. Ingestion & Speed Layer (Fixed B1/B4/B5)** | `src/ingestion/*`, `src/streaming/*`, `src/storage/stream_to_hdfs.py` | **Hoàn thành (100%)** | Lazy k-way min-heap đảm bảo `0` sự kiện ngược thời gian (`B1`/`B4`), hỗ trợ `--checkpoint-dir` (`B5`). Kafka→HDFS vượt test `kill -9` (280.000/280.000 offset). Speed Layer xử lý 80.000 sự kiện (21.558 cửa sổ, 573 cảnh báo đỏ) trong **`2.509s`** (`31.886 events/s`); F1 thật trên 494.000 mẫu đạt **`87.37%`** (Prec `97.18%`). |
| **10. Serving Layer, 5 Biểu đồ, Live Dashboard & Kiểm thử** | `src/serving/*`, `tests/test_lambda_pipeline.py`, `tests/storage/*` | **Hoàn thành (100%)** | ES bulk gán `_id` quyết định (`B2`), Kibana 7.17 NDJSON đủ schema `aggs`/`params`/`references` (`B3`), Live Web Dashboard + 5 biểu đồ PNG cập nhật; **`18/18 PASSED` trên host** & **`12/12 PASSED` trong Spark container**. |

---

## 2. SƠ ĐỒ CẤU TRÚC TỆP HIỆN TẠI (REPOSITORY MAP)

```text
Project_IT4931_BigData/
├── .env                                # Biến môi trường dùng chung cho toàn dự án
├── .gitignore                          # Chỉ bỏ qua venv, __pycache__, spark_checkpoint (GIỮ LẠI data/)
├── README.md                           # Hướng dẫn tổng quan, Docker/HDFS/Spark SQL và nghiệm thu SLA
├── docker-compose.yml                  # Cụm 8 dịch vụ Docker (Zookeeper, Kafka, HDFS, custom Spark 3.4.0, ES, Kibana)
├── docker/spark/                       # Dockerfile build mta-spark:3.4.0 (nhúng Kafka JARs) + conf Hadoop/Spark
├── scripts/                            # start_stack.ps1, hdfs_pipeline.ps1, run_queries.ps1, demo_query.ps1, smoke_test.ps1
├── run_pipeline.ps1                    # Script 1-chạm chạy Pipeline cục bộ, Pytest & mở Live Dashboard
├── requirements.txt                    # Danh sách thư viện Python 3.11+
├── docs/
│   ├── report.tex                      # Báo cáo tổng kết LaTeX chuẩn SoICT-HUST (đồng bộ HDFS/Spark SQL, Overleaf ready)
│   ├── overview.md                     # Đặc tả kỹ thuật chi tiết & Kiến trúc Lambda của dự án
│   ├── project_status.md               # [FILE NÀY] Tóm tắt hiện trạng & Handoff cho Agent/Team
│   ├── live_dashboard.html             # Interactive Live Web Dashboard (Leaflet Map + 42 đường ray MTA + Chart.js)
│   ├── kibana_dashboard.ndjson         # Saved Objects Kibana 7.17 (3 index-pattern, 1 map, 3 vis, 1 dashboard)
│   ├── storage/                        # README vận hành cụm, blockers.md (B1-B9), storage_estimate.md, Q1-Q5 CSV & evidence logs
│   └── figures/                        # Bộ 5 biểu đồ PNG (1600x1000) 100% dữ liệu thật Full-Scale 27 tuần
│       ├── fig1_kmeans_24h_profiles.png
│       ├── fig2_nyc_subway_geo_clusters.png
│       ├── fig3_wait_assessment_correlation.png
│       ├── fig4_speed_layer_zscore_alerts.png
│       └── fig5_gtfs_supply_reconciliation_f1.png
├── data/
│   ├── archive/                        # Dữ liệu gốc MTA (Turnstile 27 tuần, Locations, GTFS, Performance)
│   └── processed/                      # Dữ liệu đầu ra Full-Scale 27 tuần (440 ga / 421 complex, 4.883.240 khoảng hợp lệ)
├── src/
│   ├── ingestion/                      # flow_interpolator.py (lazy k-way min-heap), kafka_producer.py
│   ├── batch/                          # entity_resolution.py, clean_turnstile.py, kmeans_clustering.py, gtfs_supply_analysis.py, correlation_analysis.py
│   ├── storage/                        # load_raw.py, curated.py, stream_to_hdfs.py, kill_mid_batch.py, verify_stream.py, compare_engines.py
│   ├── query/                          # tables.sql, views.sql, q1..q5*.sql, run_query.py, explain_pruning.py, verify_queries.py
│   ├── streaming/                      # anomaly_detector.py, stream_processor.py (--checkpoint-dir)
│   └── serving/                        # es_indexer.py (idempotent _id), dashboard_server.py, generate_report_figures.py
├── tests/
│   ├── test_lambda_pipeline.py         # 10 Unit, Acceptance & Blocker Regression Tests (B1-B9)
│   └── storage/                        # 12 Storage, Spark SQL & Smoke Analysis Tests (8 host + 4 Spark container)
└── notebooks/
    └── exploratory_analysis.ipynb      # Notebook EDA & trực quan hóa kết quả phục vụ báo cáo
```

---

## 3. CƠ CHẾ DUAL-ENGINE (CHẠY ĐƯỢC CẢ KHI CÓ HOẶC KHÔNG CÓ DOCKER/SPARK)

Một điểm thiết kế quan trọng của mã nguồn hiện tại là **mọi module trong `src/` đều hỗ trợ `--engine auto` (Dual-Engine)**:
* **Khi chạy trên cụm Docker / Spark (`--engine spark` hoặc `scripts/hdfs_pipeline.ps1`):** Sử dụng custom image `mta-spark:3.4.0`, `Window.partitionBy`, `Spark MLlib KMeans`, `Spark SQL` trên HDFS và `Spark Structured Streaming` kết nối Kafka (`kafka:29092`), HDFS (`hdfs://namenode:9000`) và Elasticsearch (`http://elasticsearch:9200`).
* **Khi chạy trên máy cá nhân chưa bật Docker (`--engine local` hoặc `--engine auto`):** Tự động chuyển sang engine xử lý cục bộ bằng Python chuẩn với cùng công thức toán học (đồng bộ 0 dòng chênh lệch với Spark sau bản vá B8) để tái lập kết quả trong `data/processed/`.

---

## 4. HƯỚNG DẪN CHẠY DEMO & CÁC CÔNG VIỆC TIẾP THEO (NEXT STEPS FOR TEAM / AGENTS)

Toàn bộ lập trình, tích hợp nhánh `feat/hdfs-sparksql`, khắc phục `B1`–`B9`, sinh 5 biểu đồ, Live Dashboard và báo cáo LaTeX đã hoàn tất trên nhánh `main`.

### 4.1. Cách chạy Demo & Kiểm thử 1-chạm (Không cần tạo `venv` hay bật Docker)
* Chạy toàn bộ kiểm chứng cục bộ và mở **Interactive Live Web Dashboard**:
  ```powershell
  .\run_pipeline.ps1
  ```
* Chạy toàn bộ kiểm thử tự động trên host (**18/18 PASSED**, 1 file Spark SQL tự skip khi không có `pyspark`):
  ```powershell
  py -3.11 -m pytest tests/ -v
  ```

### 4.2. Chạy cụm Docker thật (HDFS, Spark SQL, Smoke Test & Kiểm chứng lại B1–B4 trên container)
1. **Khởi chạy cụm HDFS + Spark + Kafka & chạy pipeline lưu trữ + 5 query Spark SQL:**
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Groups kafka,hdfs,spark
   powershell -ExecutionPolicy Bypass -File .\scripts\hdfs_pipeline.ps1
   powershell -ExecutionPolicy Bypass -File .\scripts\run_queries.ps1
   powershell -ExecutionPolicy Bypass -File .\scripts\demo_query.ps1 2
   ```
2. **Chạy lại Smoke Test luồng realtime (xác nhận B1/B2/B4 trực tiếp trên ES/Kibana thật):**
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1
   powershell -ExecutionPolicy Bypass -File .\scripts\smoke_test.ps1 -ResetIndices
   ```
3. **Biên dịch lại PDF báo cáo trên Overleaf:** Upload tệp `docs/report.tex` cùng thư mục `docs/figures/` (5 biểu đồ mới) và `logo.png` để xuất bản PDF cuối cùng khớp 100% với slide bảo vệ.
