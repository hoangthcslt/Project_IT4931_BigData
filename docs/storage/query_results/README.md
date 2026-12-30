# Kết quả Spark SQL

Số liệu là **lượt vào (entries)**, không phải số người. Giai đoạn: 01/01/2016 - 30/06/2016 (182 ngày, 130 ngày thứ Hai-Sáu kể cả ngày lễ, 52 ngày cuối tuần).

## Cách gán ngày
Mỗi interval được gán vào ngày của **điểm giữa** (giờ đọc trừ nửa độ dài interval). Loại tháng 12/2015, tháng 7/2016 (tháng thiếu) và hai ngày biên 26/12/2015, 01/07/2016 (ngày thiếu). Giờ trong dữ liệu là giờ địa phương New York, session Spark đặt UTC để không bị đổi múi giờ.

Lọc partition dùng `year_month` từ 2016-01 đến **2016-07**, vì bản ghi ngay sau nửa đêm 01/07 thuộc về ngày 30/06.

## Nhận xét
**Q1** (`q1_monthly_vs_official.csv`): lượt vào bằng 99,44%-99,71% ridership chính thức của MTA (trung bình 99,58%). Gán theo điểm giữa thay vì theo giờ đọc làm tổng tháng lệch từ -0,067% đến +0,231% (lớn nhất là tháng 3).

**Q2** (`q2_top_complexes.csv`): cả 10 complex đông nhất đều ở Manhattan. Complex 42 St - Port Authority / Times Sq đứng đầu với 164.407 lượt vào mỗi ngày, bằng khoảng 1,3 lần Grand Central (126.822).

**Q3** (`q3_borough_weekday_weekend.csv`): ở bốn borough lớn, ngày cuối tuần chỉ bằng 49%-53% ngày thường. Staten Island chỉ 26,5%, nhưng dữ liệu ở đó chỉ có hai ga SIR.

**Q4** (`q4_top3_per_borough.csv`): ga đầu bảng mỗi borough là Times Sq/Port Authority (Manhattan), Flushing - Main St (Queens), Atlantic Av - Barclays Ctr (Brooklyn), 161 St - Yankee Stadium (Bronx), St George (Staten Island). Manhattan vượt xa: complex đứng thứ ba của Manhattan (103.299) vẫn gần gấp đôi complex đứng đầu Queens (52.896).

**Q5** (`q5_unusual_days.csv`): 10 ngày bất thường, tất cả đều **thấp**. Số turnstile báo cáo trong các ngày này bình thường (`../evidence/task3/q5_and_mapping_diagnostics.txt`), nên không phải do thiếu turnstile. Nguyên nhân dưới đây là **giải thích khả dĩ, chưa kiểm chứng** (không có nguồn trích dẫn):

| Ngày | So với trung vị | Giải thích khả dĩ, chưa kiểm chứng |
|---|---|---|
| 01/01 | -54,4% | Năm mới |
| 18/01 | -39,4% | Ngày Martin Luther King |
| 23/01, 24/01 | -66,0%, -35,1% | bão tuyết |
| 13/02 | -17,4% | thời tiết lạnh |
| 15/02 | -44,0% | Presidents' Day |
| 16/02 | -12,9% | chưa rõ (ngày sau lễ) |
| 25/03 | -15,5% | thứ Sáu Tuần Thánh |
| 28/04 | -8,5% | không có giải thích |
| 30/05 | -55,3% | Memorial Day |

## Giới hạn
- Cột `routes` lấy theo `MTA_StationLocations.csv`; file này có thể thiếu tuyến (ví dụ Atlantic Av - Barclays Ctr không có tuyến 4, 5).
- Ba tên ga bị map sai (blockers.md, B9). Số liệu của complex 211, 361, 236 bị cộng thêm lượt vào của ga khác, còn ga đúng bị thiếu. Không complex nào trong số này nằm trong bảng Q2 hay Q4 (211 đứng thứ 5 Bronx, 361 thứ 15 Bronx, 236 thứ 7 Brooklyn), và vì phần bị cộng nhầm nhỏ hơn tổng của các complex này nên ga đúng cũng không thể lọt top. Q1, Q5 không bị ảnh hưởng (tổng toàn hệ thống), Q3 không bị ảnh hưởng (borough vẫn đúng).

## Kiểm tra độc lập
`src/query/verify_queries.py` tính lại Q1 và Q2 từ 27 file TXT bằng Python thuần (không Spark, không Parquet): 4.883.723 interval, 904.488.436 lượt vào, 6 tháng và 10 hạng khớp tuyệt đối. Giới hạn: dùng chung `StationEntityResolver` và cùng luật làm sạch của job Spark, nên không phát hiện được lỗi map ga hay lỗi trong luật. Số ridership chính thức được so với `data/processed/ridership_reconciliation.json`.

So với engine local (Task 2), tổng lượt vào theo giờ đọc của tháng 1 thấp hơn 470 vì luật lọc khác nhau (B8).
