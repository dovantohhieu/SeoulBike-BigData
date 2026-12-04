# Bản đồ demo Seoul Bike cho ba người

Mỗi dòng nối một trang của bản thuyết trình với phần xử lý có thể kiểm tra trong sản phẩm. Mở notebook từ đầu. Số ô đếm riêng 16 ô mã. Bản PPTX 18/24 slide, trang HTML có đầu ra và các tệp kết quả được đóng cùng trong ZIP bàn giao.

| Người | Slide bản 18 | Slide bản 24 | Nội dung |
|---|---|---|---|
| 1 | 01–06 | 01–08 | Tệp gốc UCI 560, chất lượng chuỗi giờ và nhu cầu theo giờ |
| 2 | 07–12 | 09–16 | Spark Window, tạo tải, Parquet, Spark SQL và phép đo hiệu năng |
| 3 | 13–18 | 17–24 | Đối chiếu đầu ra, đọc bảng tháng–giờ và đánh giá dự báo |

## Vị trí trình diễn

Mở `notebooks/Demo_BigData.ipynb` hoặc chạy `python -m streamlit run app.py`. Các đường dẫn `results/` bên dưới là đường dẫn trong gói đầy đủ. Khi chạy notebook từ đầu, kết quả mới được ghi theo thư mục `runs/notebook_<thời điểm>/`. Bảng kiểm tra công khai đặt ở `evidence/`.

| 18 slide | 24 slide | Mở ở đâu | Kết quả cần chỉ |
|---|---|---|---|
| 1 | 1 | Notebook của nhóm | Tên tệp là Demo_BigData.ipynb. Bản lưu có đủ 16 ô mã đã chạy. |
| 2 | 2 | BAN_DO_DEMO.html | Ba người phụ trách lần lượt dữ liệu nguồn, quy trình Spark và kiểm chứng đầu ra. |
| 3 | 3 | Notebook mục 1, ô mã 2 | Ô 2 xác định nguồn, 8.760 hàng × 14 cột. Ô 12 cho thấy cùng một nguồn được xử lý ở ba quy mô. |
| — | 4 | data/raw/SeoulBikeData.csv | Tổng 6.172.314 lượt. Cực đại 3.556 lượt ở 18:00 ngày 19/06/2018. Ô mã 3 hiển thị cực đại, tổng và mốc giờ lấy trực tiếp từ CSV. |
| 4 | 5 | Dashboard › Xử lý Big Data trực tiếp | Kết quả có số hàng hợp lệ và câu SQL nhóm theo observation_month, hour. Có thể bấm Chạy Spark ETL để tính mới khi môi trường sẵn sàng. |
| 5 | 6 | Notebook mục 2, ô mã 4 | Mức thuê trung bình khoảng 1.256 lượt/giờ ngày trong tuần và 413 lượt/giờ cuối tuần. |
| 6 | 7 | Notebook mục 3, ô mã 5 | 0 ô thiếu, 0 giờ trùng. Cả 295 giờ 0 lượt đều ngừng dịch vụ. Độ ẩm 0% có ở 17 giờ trong 5 ngày. |
| — | 8 | Notebook mục 4, ô mã 6 | lag_1 = 1.429, lag_24 = 0, mean_6 = 481,833333. Chỉ dùng lịch sử đến hết 07:00. |
| 7 | 9 | Notebook mục 7, ô mã 12 | Mỗi cỡ thử tải có 12 thư mục tháng và 288 nhóm SQL. Hai mức tải lớn dùng hàng lặp. |
| — | 10 | Notebook mục 5, ô mã 9 và mục 4, ô mã 6 | 8.592 dòng × 21 đặc trưng. max_abs_difference = 0 theo quy ước làm tròn của nhóm. |
| 8 | 11 | Notebook mục 4, ô mã 7 | Ba lần kiểm chứng đi theo thứ tự tháng. Huấn luyện cuối 7.128 mẫu, kiểm tra cuối 1.464 giờ. |
| 9 | 12 | Dashboard › Xử lý Big Data trực tiếp › 4. SQL và kế hoạch thực thi | Range tạo 1.000.000 mã, chia 2 phân đoạn trong lần chạy lưu. BroadcastHashJoin nối các mã này với bảng gốc nhỏ. |
| 10 | 13 | Dashboard › Xử lý Big Data trực tiếp › 3. Thành quả tổng hợp bằng Spark SQL | Tháng 6 có 30 mốc, tổng 74.835 lượt. Bảng SQL lưu tổng; giá trị 2.494,50 trên slide là phép chia 74.835/30. |
| 11 | 14 | Notebook mục 7, ô mã 13, bắt đầu bằng VIEW_ROWS | 744 hàng. PartitionFilters chứa 2018-10. ReadSchema của ô này có timestamp, hour, count, temperature. Plan ETL lưu trong ZIP dùng 3 cột để xem trước. |
| — | 15 | Notebook mục 7, ô mã 14 | 3 quy mô × 2 công cụ × 3 lượt. So cùng phép lọc và nhóm theo 24 giờ trong ngày. |
| 12 | 16 | Notebook mục 7, ô mã 14, kết quả đã lưu ngày 03/12 | pandas 0,521 giây / 268,75 MiB. Spark 6,241 giây / 681,43 MiB. Bảng trên slide làm tròn RSS đến một chữ số thập phân. |
| 13 | 17 | Notebook mục 7, ô mã 12; results/lab/1000000/summary.json | 1.000.000 hàng, 288 nhóm; cộng rows của tháng 10 được 84.816 hàng lặp. SQL khớp pandas = True. |
| 14 | 18 | Notebook mục 5, ô mã 9 rồi mục 6, ô mã 10 | HGB có MAE kiểm chứng 112,40 và MAE kiểm tra 72,07. MAE giờ trước 200,31. Random Forest có MAE kiểm tra 67,27. |
| 15 | 19 | Bản đồ demo › biểu đồ tháng 1 và tháng 6; bảng CSV của Spark | Đường trên slide có 24 giá trị trung bình mỗi tháng. Dashboard gốc vẽ tổng của từng tháng, nên cần chia cho số mốc trước khi so. |
| — | 20 | Notebook mục 7, ô mã 16, kết quả đã lưu | 366 giờ cao điểm có MAE 100,80; 1.098 giờ ngoài cao điểm có MAE 62,50 lượt/giờ. |
| 16 | 21 | Notebook mục 7, ô MONTH và ô TARGET | Dòng 18h tháng 10 có 59.166 lượt trên 31 ngày. Khi mở lại dịch vụ, HGB dự báo 148,33 so với 1.040 lượt thực tế. Mốc mặc định lưu trong ô 15 là 08:00 ngày 01/10. |
| — | 22 | Dashboard › Xử lý Big Data trực tiếp › 2. Parquet có phân vùng | 12 tháng là bố trí thư mục. Spark dùng local[2], một máy. Việc nhân dữ liệu không tạo ra lịch sử mới. |
| 17 | 23 | Notebook mục 7, ô mã 12 và ô mã 16 | Ba quy mô đều có 288 nhóm khớp. Biên bản lưu số giờ kiểm tra, cỡ ETL và mã trả về của kiểm thử. |
| 18 | 24 | Notebook › Tài liệu đối chiếu và thư mục data | Nguồn dùng để học và chấm là Seoul Bike Sharing Demand, UCI 560. |

## Đọc đúng kết quả

- 8.760 giờ quan sát thật của Seoul dùng để phân tích và dự báo. Hai mức 100.000 và 1.000.000 hàng lặp lại quan sát gốc để đo xử lý trên Spark local[2].
- Bảng SQL đủ 12 tháng × 24 giờ có 288 nhóm. Truy vấn đã chọn một tháng và phép benchmark theo giờ có 24 nhóm.
- Ở ô mã 13, truy vấn theo tháng đọc bốn cột dữ liệu để tính cả nhiệt độ trung bình. Plan lọc lưu trong ETL chỉ đọc ba cột cho phép chiếu khác.
- Slide hiệu năng dùng trung vị ba lần ở lần chạy đầy đủ 03/12/2026. Trong cấu hình trình bày nhanh, notebook dùng lại bảng tham chiếu đính kèm. Đọc nhãn đầu ra trước khi so số đo.

[Dữ liệu gốc tại UCI](https://archive.ics.uci.edu/dataset/560/seoul+bike+sharing+demand) · [Notebook dự án](../notebooks/Demo_BigData.ipynb) · [Bảng hiệu năng 03/12](../evidence/verification/benchmark_summary_20261203.csv)
