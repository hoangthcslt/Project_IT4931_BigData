# ============================================================================
# PROJECT STATUS & AI CODING AGENT HANDOFF GUIDE
# NYC Transit Real-Time Passenger Flow & Overcrowding Analytics System (IT4931)
# ============================================================================

> **Dành cho thành viên nhóm & AI Coding Agents:**  
> Tài liệu này tóm tắt chính xác hiện trạng mã nguồn, dữ liệu, kết quả thực nghiệm đã chạy và danh sách công việc tiếp theo (Next Steps). Khi bắt đầu phiên làm việc mới với AI Agent, chỉ cần yêu cầu Agent đọc `docs/overview.md` và `docs/project_status.md`.

---

## 1. TỔNG QUAN HIỆN TRẠNG (WHERE WE ARE NOW)

Dự án đã hoàn thành **toàn bộ 3 giai đoạn kỹ thuật cốt lõi**:
* **Giai đoạn 1:** Đặc tả kiến trúc Lambda & Khảo sát thực nghiệm dữ liệu nguồn.
* **Giai đoạn 2:** Xây dựng trọn vẹn Pipeline mã nguồn 4 tầng (`Ingestion`, `Batch`, `Speed`, `Serving`) với cơ chế **Dual-Engine (Zero-Heavy-Dependency)** không cần cài `venv` nặng máy.
* **Giai đoạn 3:** Chạy thực nghiệm **Full-Scale trên toàn bộ 27 tệp tuần (5.254.533 dòng)**, xuất bộ 4 biểu đồ báo cáo (`docs/figures/*.png`), xây dựng **Interactive Live Web Dashboard** (`docs/live_dashboard.html`), kịch bản chạy 1-chạm (`run_pipeline.ps1`) và vượt qua **7/7 bài kiểm thử tự động `pytest` (100% PASSED)**.

### Trạng thái từng hạng mục:

| Hạng mục / Tầng kiến trúc | Tệp tin chính | Trạng thái | Kết quả kiểm chứng thực tế |
| :--- | :--- | :---: | :--- |
| **1. Hạ tầng & Cấu hình** | `docker-compose.yml`, `.env`, `requirements.txt` | **Hoàn thành (100%)** | Đã cấu hình đầy đủ 8 container (`Zookeeper`, `Kafka`, `HDFS NameNode/DataNode`, `Spark Master/Worker`, `Elasticsearch`, `Kibana`) + biến môi trường `.env`. |
| **2. Dữ liệu nguồn (`data/archive/`)** | `TurnstileData/` (27 files), `MTA_StationLocations.csv`, `NYC_TransitSubway/`, `NYC_TransitPerformance/` | **Hoàn thành (100%)** | Đã bỏ `data/` khỏi `.gitignore` và đẩy trực tiếp lên GitHub để mọi thành viên clone về chạy ngay không cần tải ngoài. |
| **3. Entity Resolution & Spatial Join** | `src/batch/entity_resolution.py` | **Hoàn thành (100%)** | Ánh xạ **459/459 (100.00%)** tổ hợp trạm MTA Subway hợp lệ sang `Station ID / Complex ID` và tọa độ chuẩn; tự động lọc bỏ 22 tổ hợp ngoại lai (`PTH`, `RIT`). |
| **4. Batch Layer: Làm sạch, RECOVR AUD, Complex ID & Đối chiếu Ridership** | `src/batch/clean_turnstile.py` | **Hoàn thành (100%)** | Quét **toàn bộ 27 tệp tuần (5.254.533 dòng)**: lọc 314.371 dòng ngoại lai, 555 nhiễu kiểm toán `RECOVR AUD` (trong 26.121 bản ghi), 51.315 lỗi quay ngược bộ đếm ($\Delta < 0$) và 700 xung ảo $\rightarrow$ **4.883.241 khoảng hợp lệ** (437 ga / 418 tổ hợp `Complex ID`). Ghi 8 phân vùng nén giảm **`91.88%`** dung lượng; đối chiếu với `Total Ridership - Subways` chính thức của MTA 6 tháng H1 2016 đạt **`99.54%` (`MAPE = 0.46%`)**. |
| **5. Batch Layer: Pure Behavioral K-Means (`Entries - Exits` PCA)** | `src/batch/kmeans_clustering.py` | **Hoàn thành (100%)** | Phân cụm **437 nhà ga** thuần túy bằng sóng lưu lượng hướng ròng `6D L2-Normalized (Entries - Exits)` + `PCA(1D)` (**ZERO location/borough bias**, PC1 giải thích 70,1% phương sai). Tách tự nhiên 3 cụm: *CBD Financial & Office Hub* (100 ga, AM Entry 34,3%), *All-Day Commercial & Tourist Hub* (108 ga), *Residential Commuter Satellite* (229 ga, AM Entry 77,7%). Đạt **Silhouette = `0.6727`** ($K=2: 0.790$, $K=3: 0.673$, $K=4: 0.663$). |
| **6. Batch Layer: GTFS Schedule Supply & Đường ray màu MTA** | `src/batch/gtfs_supply_analysis.py` | **Hoàn thành (100%)** | Khai thác toàn bộ 37,6 MB GTFS (`stop_times.txt` 554.717 dòng, `trips.txt` 20.622 chuyến, `routes.txt`, `shapes.txt`, `transfers.txt`). Tính chỉ số áp lực Cung–Cầu **`Passengers / Scheduled Train`** cho 435 ga (phát hiện điểm nghẽn `Flushing - Main St` đứng #3 toàn NYC: 183,6 khách/tàu) và xuất **42 tuyến đường ray màu chuẩn MTA** (`nyc_subway_shapes.json`). |
| **7. Batch Layer: Tương quan KPI Trễ tàu & XML Variety** | `src/batch/correlation_analysis.py` | **Hoàn thành (100%)** | Ghép nối **147 bản ghi tháng-tuyến** trên 21 tuyến năm 2016 với `Subway Wait Assessment` ($r = -0.2276$) và `OTP Terminal` ($r = -0.1110$); xác thực 84 chỉ số bán cấu trúc XML từ `Performance_NYCT.xml`. |
| **8. Ingestion & Speed Layer: Streaming & Đánh giá F1 Dữ liệu thật** | `src/ingestion/*`, `src/streaming/*` | **Hoàn thành (100%)** | Thông lượng **~4.978 – 67.875 events/s**, độ trễ **`1.179 giây` (< 3s)**. Quét độ nhạy ngưỡng $Z \in \{2.0, 2.5, 3.0, 3.5\}$ trên **490.620 quan sát thực tế** 27 tuần: chọn $Z = 3.0$ đạt **Precision `97.16%`**, **Recall `79.32%`**, **F1-Score `87.34%`** (vượt chỉ tiêu `> 85%` không dùng dữ liệu synthetic). |
| **9. Serving Layer, 5 Biểu đồ thật & Live Dashboard có Đường ray MTA** | `src/serving/es_indexer.py`, `dashboard_server.py`, `generate_report_figures.py` | **Hoàn thành (100%)** | 4 chỉ mục Elasticsearch (`geo_point`), 4-panel Kibana NDJSON (`docs/kibana_dashboard.ndjson`), **Live Web Dashboard (`docs/live_dashboard.html`)** vẽ 42 tuyến đường ray màu chuẩn MTA + bảng Cung-Cầu + Top 10 Complex ID, cùng **5 biểu đồ PNG 100% dữ liệu thật** tại `docs/figures/`. |
| **10. Notebook & Bộ 9 Unit/Acceptance Tests (`pytest`)** | `notebooks/exploratory_analysis.ipynb`, `tests/test_lambda_pipeline.py`, `run_pipeline.ps1` | **Hoàn thành (100%)** | Bộ **9/9 kiểm thử tự động `pytest` PASSED (100%)** xác thực toàn bộ dữ liệu thật (Entity Resolution 100%, Ridership Match 99,54%, Nén 91,88%, Pure Behavioral Silhouette 0,6727, GTFS Supply, Real-Data F1 87,34%, Latency 1,18s). |

---

## 2. SƠ ĐỒ CẤU TRÚC TỆP HIỆN TẠI (REPOSITORY MAP)

```text
Project_IT4931_BigData/
├── .env                                # Biến môi trường dùng chung cho toàn dự án
├── .gitignore                          # Chỉ bỏ qua venv, __pycache__, spark_checkpoint (GIỮ LẠI data/)
├── README.md                           # Hướng dẫn tổng quan và cách cài đặt, vận hành
├── docker-compose.yml                  # Cụm 8 dịch vụ Docker (Zookeeper, Kafka, HDFS, Spark, ES, Kibana)
├── run_pipeline.ps1                    # Script 1-chạm chạy toàn bộ Pipeline, Pytest & mở Live Dashboard
├── requirements.txt                    # Danh sách thư viện Python 3.11+
├── docs/
│   ├── report.tex                      # Báo cáo tổng kết đồ án LaTeX chuẩn SoICT-HUST (Overleaf ready)
│   ├── overview.md                     # Đặc tả kỹ thuật chi tiết & Kiến trúc Lambda của dự án
│   ├── project_status.md               # [FILE NÀY] Tóm tắt hiện trạng & Handoff cho Agent/Team
│   ├── live_dashboard.html             # Interactive Live Web Dashboard (Leaflet Map + Chart.js + Live Sim)
│   ├── kibana_dashboard.ndjson         # Tệp cấu hình Saved Objects import 1-click vào Kibana
│   └── figures/                        # Bộ 4 biểu đồ PNG (1600x1000) từ tập dữ liệu Full-Scale 27 tuần
│       ├── fig1_kmeans_24h_profiles.png
│       ├── fig2_nyc_subway_geo_clusters.png
│       ├── fig3_wait_assessment_correlation.png
│       └── fig4_speed_layer_zscore_alerts.png
├── data/
│   ├── archive/                        # Dữ liệu gốc MTA (Turnstile 27 tuần, Locations, GTFS, Performance)
│   └── processed/                      # Dữ liệu đầu ra Full-Scale 27 tuần (5,25 triệu dòng):
│       ├── clean_turnstile_summary.json# Thống kê phễu làm sạch 5.254.533 dòng (4.883.723 dòng hợp lệ)
│       ├── es_index_mappings.json      # Schema 4 chỉ mục Elasticsearch (kèm geo_point)
│       ├── station_baseline.json       # 73.416 hồ sơ lịch sử (Mean, Std theo 437 trạm/thứ/giờ)
│       ├── station_clusters.json       # Kết quả phân cụm K-Means 437 trạm (Silhouette = 0.6777)
│       ├── correlation_results.json    # Tương quan 147 bản ghi tháng-tuyến trên 21 tuyến tàu năm 2016
│       └── realtime_alerts.json        # Kết quả Sliding Window 15m (80.000 micro-events, 691 cảnh báo Z>3)
├── src/
│   ├── ingestion/
│   │   ├── flow_interpolator.py        # Nội suy chu kỳ 4h thành micro-events theo giờ cao điểm + Poisson
│   │   └── kafka_producer.py           # Producer đẩy dữ liệu vào Kafka (chế độ interpolate / replay)
│   ├── batch/
│   │   ├── entity_resolution.py        # Ánh xạ 100% tên trạm Turnstile sang MTA_StationLocations.csv
│   │   ├── clean_turnstile.py          # Làm sạch bộ đếm (Lag window), ghi Parquet & tính Baseline
│   │   ├── kmeans_clustering.py        # Spark MLlib K-Means gom cụm hành vi nhà ga 24h
│   │   └── correlation_analysis.py     # Tương quan lưu lượng với MTA Wait Assessment & OTP (ISO-8859-1)
│   ├── streaming/
│   │   ├── anomaly_detector.py         # Thuật toán Z-Score & phân loại mức độ quá tải
│   │   └── stream_processor.py         # Spark Structured Streaming (15m window, 1m slide)
│   └── serving/
│       ├── es_indexer.py               # Quản lý chỉ mục geo_point & Bulk đồng bộ vào Elasticsearch
│       ├── dashboard_server.py         # Tạo Live HTML Dashboard, Kibana NDJSON & FastAPI Server (:8050)
│       └── generate_report_figures.py  # Xuất 4 biểu đồ PNG chất lượng cao vào docs/figures/
├── tests/
│   └── test_lambda_pipeline.py         # Bộ 7 Unit & Acceptance Tests kiểm chứng toàn bộ SLA nghiệm thu
└── notebooks/
    └── exploratory_analysis.ipynb      # Notebook EDA & trực quan hóa kết quả phục vụ báo cáo
```

---

## 3. CƠ CHẾ DUAL-ENGINE (CHẠY ĐƯỢC CẢ KHI CÓ HOẶC KHÔNG CÓ DOCKER/SPARK)

Một điểm thiết kế quan trọng của mã nguồn hiện tại là **mọi module trong `src/` đều hỗ trợ `--engine auto` (Dual-Engine)**:
* **Khi chạy trên cụm Docker / Spark (`--engine spark` hoặc `spark-submit`):** Sử dụng `SparkSession`, `Window.partitionBy`, `Spark MLlib KMeans`, `Spark Structured Streaming` kết nối trực tiếp tới Kafka (`localhost:9092`), HDFS (`hdfs://namenode:9000`) và Elasticsearch (`http://localhost:9200`).
* **Khi chạy trên máy cá nhân chưa bật Docker (`--engine local` hoặc `--engine auto`):** Tự động chuyển sang engine xử lý cục bộ bằng Python chuẩn để tính toán chính xác cùng công thức toán học và cập nhật các tệp kết quả trong `data/processed/`. Nhờ vậy, bất kỳ thành viên nào cũng có thể test code ngay lập tức chỉ với Python.

---

## 4. HƯỚNG DẪN CHẠY DEMO & CÁC CÔNG VIỆC TIẾP THEO (NEXT STEPS FOR TEAM / AGENTS)

Toàn bộ phần lập trình, xử lý dữ liệu Full-Scale 27 tuần, kiểm thử tự động (`pytest`) và Dashboard trực quan hóa đã hoàn tất 100%. Khi thành viên khác hoặc AI Coding Agent tiếp nhận dự án, dưới đây là cách vận hành và các bước chuẩn bị bảo vệ đồ án:

### 4.1. Cách chạy Demo & Kiểm thử 1-chạm (Không cần cài `venv` hay bật Docker)
* Chạy toàn bộ quy trình kiểm chứng và tự động mở giao diện **Interactive Live Web Dashboard**:
  ```powershell
  .\run_pipeline.ps1
  ```
* Hoặc khởi chạy Dashboard dưới dạng **FastAPI Live Server** tại `http://127.0.0.1:8050`:
  ```powershell
  python src/serving/dashboard_server.py --serve
  ```
* Chạy bộ 7 bài kiểm thử nghiệm thu tự động (`7/7 PASSED`):
  ```powershell
  python -m pytest tests/ -v
  ```

### 4.2. Các hạng mục tùy chọn tiếp theo (Khi chuẩn bị báo cáo & bảo vệ đồ án)
1. **Triển khai thực tế trên cụm Docker Compose (Khi demo hạ tầng container):**
   * Bật Docker Desktop (RAM $\ge 8\text{ GB}$) và khởi chạy 8 container:
     ```bash
     docker compose up -d
     ```
   * Đẩy toàn bộ dữ liệu từ `data/processed/*.json` vào cụm Elasticsearch thật:
     ```bash
     python src/serving/es_indexer.py --init-index --sync-all
     ```
   * Mở Kibana tại `http://localhost:5601` $\rightarrow$ `Stack Management` $\rightarrow$ `Saved Objects` $\rightarrow$ `Import` tệp `docs/kibana_dashboard.ndjson`.
2. **Soạn thảo Báo cáo tổng kết (Word / LaTeX) & Slide thuyết trình:**
   * Sử dụng trực tiếp bộ 4 biểu đồ độ phân giải cao trong `docs/figures/` (`fig1` $\rightarrow$ `fig4`) và bảng số liệu thực nghiệm Full-Scale 27 tuần trong `data/processed/clean_turnstile_summary.json`, `station_clusters.json`, `correlation_results.json`, `realtime_alerts.json`.
