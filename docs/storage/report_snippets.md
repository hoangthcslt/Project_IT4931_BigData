# Đoạn văn dán vào README.md và report.tex

Các file đó **không** bị sửa tự động. Số dòng tham chiếu theo commit `3e3c88c`.

## A. Những chỗ cần thay

| Vị trí | Đang ghi | Thay bằng |
|---|---|---|
| `README.md:94` | `~656 MB` | `693,6 MB (661,5 MiB, checkout trên Windows)` |
| `docs/report.tex:236` | `656 MB thô` | `693,6 MB thô` |
| `README.md:128-129`, `docs/report.tex:376-377` | `bitnami/spark:3.4.0` | `mta-spark:3.4.0` (build từ `apache/spark:3.4.0-python3`) |
| `docs/report.tex:136` | `nén lưu trữ phân vùng theo tháng giảm 91,88%` | đoạn C |
| `docs/report.tex:440` | `đạt tỷ lệ giảm dung lượng đĩa 91,88%` | đoạn C |
| `docs/report.tex:622`, `README.md:259` | dòng bảng `91,88%` | đoạn D |
| `README.md:212-220` | `spark-submit --master spark://localhost:7077` từ host | đoạn B (README) |

Lưu ý về số dòng interval: báo cáo ghi **4.883.241** (engine local). Bảng Parquet trên HDFS do Spark tạo có **4.883.723** (nhiều hơn 482, xem blockers.md B8). Nêu rõ engine nào khi trích số.

## B. README.md: chạy hạ tầng

Bảng dịch vụ:

```markdown
| **Spark Master** | `mta-spark:3.4.0` (từ `apache/spark:3.4.0-python3`) | `8080`, `7077` | Quản lý tài nguyên cụm Spark |
| **Spark Worker** | `mta-spark:3.4.0` | `8081` | Thực thi Spark batch, SQL và Structured Streaming |
```

Lệnh chạy:

````markdown
### Lưu trữ HDFS và truy vấn Spark SQL (Windows PowerShell)

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Groups kafka,hdfs,spark
powershell -ExecutionPolicy Bypass -File .\scripts\hdfs_pipeline.ps1   # khoảng 48 phút
powershell -ExecutionPolicy Bypass -File .\scripts\run_queries.ps1
```

Chi tiết: [docs/storage/README.md](docs/storage/README.md).
````

## C. report.tex: lưu trữ HDFS

Câu ngắn (thay ở tóm tắt và chương kết quả):

```latex
dữ liệu lưu trên HDFS dạng Parquet (Snappy), phân vùng theo \texttt{year\_month}, chiếm 23,0~MB so với 693,6~MB TXT thô (nhỏ hơn khoảng 96,7\%; đây không phải tỷ lệ nén thuần vì số dòng đã được lọc và các cột đã thay đổi)
```

Mục mới:

```latex
\section{Lưu trữ trên HDFS}
Dữ liệu được tổ chức thành ba vùng: \texttt{/mta/raw/} (27 tệp TXT gốc, 693,6~MB),
\texttt{/mta/curated/turnstile/} (8 tệp Parquet Snappy, 23,0~MB, 4.883.723 khoảng lưu lượng,
phân vùng theo \texttt{year\_month}) và \texttt{/mta/stream/raw/} (sự kiện mô phỏng đọc từ Kafka
bằng Spark Structured Streaming, giữ lại \texttt{topic}, \texttt{partition}, \texttt{offset}).
Do cụm chỉ có một DataNode, hệ số nhân bản đặt bằng 1.

Job làm sạch ban đầu phân vùng theo cả \texttt{station\_id}, sinh 32.691 tệp (trung bình 7,5~KB);
sau khi gộp lại chỉ còn 8 tệp. Luồng Kafka--HDFS được kiểm thử bằng cách dừng êm và buộc tắt
(\texttt{kill -9}) driver giữa một micro-batch: toàn bộ 280.000 offset có mặt đúng một lần
(khi đọc thư mục gốc bằng Spark, tức là theo \texttt{\_spark\_metadata}).
```

## D. Dòng bảng nghiệm thu

Chỉ tiêu cũ "giảm > 60% dung lượng":

```latex
Tối ưu dung lượng lưu trữ & Giảm $> 60\%$ & 693,6~MB TXT $\rightarrow$ 23,0~MB Parquet (giảm 96,7\%, gồm cả lọc dòng và đổi cột) & \textbf{\color{accentgreen}ĐẠT} \\
```

```markdown
| **Dung lượng lưu trữ** | Giảm $> 60\%$ | **693,6 MB TXT → 23,0 MB Parquet (giảm 96,7%, gồm cả lọc dòng và đổi cột)** | ✅ PASSED |
```

## E. report.tex: Spark SQL

```latex
\section{Truy vấn Spark SQL}
Ba external table được định nghĩa trên HDFS (turnstile Parquet, ridership chính thức của MTA,
danh mục ga). Số liệu là lượt vào (\textit{entries}), giai đoạn 01/01--30/06/2016, mỗi khoảng
được gán vào ngày của điểm giữa.

\begin{itemize}
  \item Lượt vào theo tháng đạt 99,44\%--99,71\% ridership chính thức (trung bình 99,58\%).
  \item Mười tổ hợp ga đông nhất đều ở Manhattan; dẫn đầu là Times Sq -- Port Authority với
        164.407 lượt vào mỗi ngày, tiếp theo là Grand Central (126.822) và Herald Sq (103.299).
  \item Ở bốn quận lớn, ngày cuối tuần bằng 49\%--53\% ngày thường; Staten Island 26,5\%
        (chỉ có hai ga).
  \item Ga đầu bảng mỗi quận: Times Sq (Manhattan), Flushing -- Main St (Queens),
        Atlantic Av (Brooklyn), 161 St -- Yankee Stadium (Bronx), St George (Staten Island).
  \item Có 10 ngày thấp bất thường (robust z theo median/MAD, ngưỡng 3,5). Nhiều ngày trùng
        ngày lễ hoặc có thể do thời tiết; đây là giải thích khả dĩ, chưa kiểm chứng.
\end{itemize}

Lọc theo \texttt{year\_month} cho tháng 3/2016 chỉ đọc 2/8 tệp (7,4~MB thay vì 23,0~MB),
kết quả không đổi. Kết quả Q1 và Q2 được tính lại độc lập bằng Python từ TXT thô và khớp
hoàn toàn (dùng chung bộ chuẩn hóa ga và luật làm sạch).
```

## F. report.tex: ước lượng dung lượng

```latex
\section{Ước lượng dung lượng}
Giả định lượng dữ liệu mỗi tuần như 27 tuần đã đo, không tăng trưởng, 1 bản sao
(3 bản sao thì nhân 3).

\begin{table}[H]
\centering
\caption{Dung lượng đo được và dự báo.}
\begin{tabular}{lrrr}
\toprule
Thành phần & 27 tuần & 1 năm & 5 năm \\
\midrule
Dữ liệu thật: TXT + Parquet & 717 MB & 1,4 GB & 6,9 GB \\
Sự kiện mô phỏng (Parquet) & -- & 13 GB & 65 GB \\
Kafka, giữ 7 ngày (mô phỏng) & -- & 2,6 GB & 2,6 GB \\
Elasticsearch, cận trên (mô phỏng) & -- & 25 GB & 123 GB \\
\bottomrule
\end{tabular}
\end{table}
```

Công thức và giả định đầy đủ: `docs/storage/storage_estimate.md`.
