# Rà soát đề tài 04 · Dự báo lượt thuê xe đạp công cộng ở Seoul

Ngày kiểm tra 03/12/2026. Đã đối chiếu đề cương của giảng viên, CSV trong ZIP, dữ liệu tải lại từ UCI, mã chạy, dự báo từng giờ, các bảng và hình trong PowerPoint. Các số bên dưới dùng dấu phẩy thập phân. Trong ZIP, xem bảng tại `results/` và biên bản tại `results/verification/`. Trên GitHub, các tệp tương ứng nằm trong `evidence/` và `evidence/verification/`.

## 1. Đúng đề và đúng nguồn dữ liệu

Đề tài số 04 yêu cầu dự báo nhu cầu thuê xe bằng hồi quy, kiểm chứng chéo theo thời gian và Spark ML Pipeline. Câu hỏi mà nhóm thực sự trả lời được là “khi đã chốt số liệu của giờ trước, hệ thống xe đạp công cộng ở Seoul sẽ ghi nhận bao nhiêu lượt thuê trong giờ tiếp theo?”. UCI chỉ ghi nhận lượt thuê thành công, gộp toàn hệ thống. Muốn biết trạm nào thiếu xe hoặc bao nhiêu người bỏ cuộc cần thêm dữ liệu từng trạm, tồn xe và lượt yêu cầu.

| Nguồn trong đề cương | Số liệu kiểm tra trên tệp | Vai trò trong bài |
|---|---|---|
| UCI 560 · Seoul Bike Sharing Demand | CSV 8.760 dòng × 14 cột, một dòng/giờ, 01/12/2017–30/11/2018 | Toàn bộ quan sát dùng cho EDA, tạo đặc trưng, huấn luyện và kiểm tra |
| UCI 275 · Bike Sharing Dataset | Capital Bikeshare, Hoa Kỳ, 2011–2012. Tệp hour.csv có 17.379 dòng dữ liệu sau khi bỏ dòng tiêu đề | Nguồn còn lại trên cùng dòng đề cương. Số “khoảng 17 nghìn” không thể dùng để mô tả Seoul |
| Thử tải 100.000 và 1.000.000 dòng | Lặp lại hàng từ 8.760 giờ gốc | Chỉ đo xử lý dữ liệu. Tất cả mô hình dùng tập giờ thực duy nhất |

Đã tải lại bản ZIP chính thức của UCI 560 và so CSV theo byte. Tệp trong bài có 604.166 byte, SHA-256 `373339b71a8935d69e9af0abf26a70744632119862eeb3919efb389a7b749c60`. Giấy phép CC BY 4.0, DOI 10.24432/C5F62R. Tác giả dữ liệu được ghi theo mục trích dẫn của UCI. [UCI 560](https://archive.ics.uci.edu/dataset/560/seoul+bike+sharing+demand) · [UCI 275](https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset) · [Đề cương của giảng viên, trang 2, 3, 5 và 6](https://drive.google.com/file/d/1bHKkSoT1uwLvbT70im-9z-k-TtMjlNgu/view).

## 2. Đối chiếu thang điểm của thầy

| Nội dung | Trọng số | Đã kiểm tra và giới hạn |
|---|---:|---|
| Khảo sát và hiểu dữ liệu | 15% | Có nguồn, giấy phép, nhãn, khoảng thời gian, chu kỳ giờ và số 0. Có 295 giờ ngừng dịch vụ và 17 giờ độ ẩm bằng 0 trên 5 ngày. Giữ nguyên quan sát và nêu nghi vấn về độ ẩm. |
| Tiền xử lý và đặc trưng | 15% | Lưới thời gian đủ, không có giờ trùng hoặc ô thiếu. Sau 168 giờ khởi tạo còn 8.592 mẫu × 21 đặc trưng. Hai cách tạo đặc trưng bằng pandas và Spark trùng tới từng giá trị trong lần kiểm. |
| Mô hình và đánh giá | 25% | Có ba mốc so sánh lấy giờ trước, cùng giờ hôm trước và cùng giờ tuần trước. Có Ridge, Random Forest, HistGradientBoosting và Spark Random Forest. Chọn mô hình qua ba tháng kiểm chứng, chấm MAE/RMSE/MAPE trên giai đoạn cuối. |
| Yếu tố dữ liệu lớn | 20% | Spark Window, ML Pipeline, ghi Parquet phân vùng tháng và đọc qua Spark SQL. So pandas và Spark trên ba quy mô × hai công cụ × ba lần lặp. Thầy cho phép nhân dữ liệu khi bộ gốc nhỏ. Chỉ đo trên một máy. |
| Trực quan, demo và ứng dụng | 10% | Có biểu đồ bằng số thực, notebook cho đổi tháng và giờ cần dự báo, dashboard và bản HTML ngoại tuyến. Số liệu có thể giúp dự kiến giờ đông khách ở mức toàn hệ thống. |
| Báo cáo, mã nguồn, thuyết trình | 15% | Báo cáo PDF 16 trang, slide PowerPoint 18 trang theo bảy phần, notebook, README, kho mã và hướng dẫn cho bốn người. Cần điền thông tin hành chính trên bìa trước khi nộp. |

Đây là tiêu chí và trọng số của giảng viên. Đề tài dự báo số lượt nên đánh giá bằng sai số hồi quy. Precision, Recall, F1 và ma trận nhầm lẫn trong mục phân loại chỉ phù hợp khi có nhãn lớp.

## 3. Kiểm tra cách chia thời gian và hiểu đúng các chỉ số

1. Với giờ cần dự báo t, số lượt thuê và thời tiết quan sát mới nhất lấy từ t−1. Mô hình dùng 6 độ trễ lượt thuê, 3 trung bình lịch sử, 5 biến thời tiết của giờ trước, 6 đặc trưng tuần hoàn và 1 cờ cuối tuần. Lịch của giờ t luôn biết trước. Khi dịch vụ đóng, nhóm giữ nhãn 0.
2. Ba lần kiểm chứng diễn ra trong tháng 6, 7 và 8/2018. Mỗi lần chỉ học bằng dữ liệu sớm hơn tháng được chấm. HGB có MAE trung bình ba tháng thấp nhất, 112,40 lượt/giờ. Tháng 9 được dùng khi huấn luyện lần cuối. Mô hình cuối học từ 7.128 mẫu trước tháng 10.
3. Chấm 1.464 giờ tháng 10–11/2018. Mỗi bước cập nhật lịch sử bằng số thật vừa quan sát rồi dự báo một giờ tiếp theo. Ví dụ lúc 07:00 ngày 01/10 ghi 1.429 lượt, HGB dự báo 1.783,01 cho 08:00, thực tế có 2.101, thấp hơn 317,99 lượt.
4. HGB có MAE 72,07 lượt/giờ và RMSE 118,34. Mốc lấy giờ trước có MAE 200,31, tương đương HGB giảm MAE 64,02%. MAPE 23,81% được tính trên 1.313/1.464 giờ có lượt thuê dương (89,69%). MAE và RMSE tính đủ cả 151 giờ bằng 0 trong tập kiểm tra.
5. Random Forest có MAE 67,27 trên hai tháng cuối. Nhóm giữ lựa chọn HGB theo quy tắc kiểm chứng đã công bố. Giờ cao điểm 07–09h và 17–19h có MAE 100,80 trên 366 giờ, so với 62,50 ở 1.098 giờ còn lại. Bảng theo nhóm và dự báo từng giờ cho phép kiểm lại.
6. Giai đoạn kiểm tra từng chồng lấn với thử nghiệm thăm dò của nhóm. Các kết quả mô tả phép đánh giá hồi cứu. Để đánh giá triển khai, cần thêm một giai đoạn hoàn toàn mới sau khi đã chốt phương pháp.

## 4. Lỗi và điểm mơ hồ đã sửa

| Vị trí | Vấn đề phát hiện và cách sửa |
|---|---|
| Kiểm tra dữ liệu | Tính số giờ khuyết và số bản ghi độ ẩm bằng 0 từ CSV. Chặn chuỗi có mốc lệch phút dù khoảng cách giữa các dòng vẫn bằng một giờ. Không tự thay 17 giá trị độ ẩm khi thiếu hồ sơ cảm biến. |
| Notebook | Chế độ huấn luyện đầy đủ dựng mô hình và bảng kết quả từ mã nguồn, dùng bảng tham chiếu cố định để đối chiếu. Mỗi lần chạy dùng thư mục riêng. Biên bản thành công cũ hết hiệu lực nếu chạy lỗi. |
| Ô dự báo theo giờ và dashboard | Kiểm tra mốc giờ, mô hình được hỗ trợ và ranh giới thời gian huấn luyện. Khi chấm, tách các dự báo ngoài mẫu khỏi đầu vào nằm trong giai đoạn mô hình đã học. |
| Lệnh chạy toàn bộ | Lệnh tổng chạy đủ ba quy mô Spark như notebook và ghi kết quả từng quy mô. |
| Đo hiệu năng | Bộ đo trước đây có thể cộng thêm các tiến trình khác do bộ điều khiển tạo ra. Bộ đo mới theo dõi đúng tiến trình xử lý của từng lượt và các tiến trình con, gồm JVM. Phát hiện lần đo thiếu mẫu bộ nhớ, ghi riêng thời gian toàn tiến trình và thời gian ETL. |
| Báo cáo và bộ bảo vệ | Thay ví dụ chỉ số minh họa bằng hai giờ có thật trích từ predictions.csv. Nêu tháng 9 dùng ở bước nào, giới hạn của dữ liệu một thành phố, cách xử lý 0 khi tính MAPE và cách giải thích thứ hạng mô hình. |
| Slide | Giữ bố cục bảy phần. Bổ sung câu hỏi vận hành, dữ liệu được phép dùng lúc dự báo, nghiên cứu liên quan, ý nghĩa của biểu đồ 24 dự báo liên tiếp và sai số cao điểm. Đối chiếu 8 bảng, 108 giá trị trên 3 biểu đồ cùng bảng tính nhúng. Bản PowerPoint là bản dùng khi bảo vệ. |

## 5. Kết quả khi chạy lại

Cả chế độ đầy đủ (huấn luyện mới và đo lại hiệu năng) và chế độ nhanh (mô hình và bảng đo đính kèm) đều chạy đủ 16/16 ô mã. Gói đầy đủ lưu sẵn notebook có kết quả. Đã chạy 17/17 kiểm thử, gồm kiểm tra Spark và dashboard. Toàn bộ 10.248 dự báo ở 1.464 mốc giờ của 7 phương pháp khớp bảng nhóm đã lưu, sai khác lớn nhất dưới 0,000000000001 lượt. Python 3.12, Java 17 trong môi trường Linux. Lần kiểm tra tại máy dùng IPython trong tiến trình mới. Windows và Colab của nhóm chưa được thử trực tiếp.

Cả ba quy mô ETL cho 288 nhóm tháng–giờ khớp pandas. Thí nghiệm thời gian tách riêng so sánh cùng phép tổng hợp theo 24 giờ. Bảng dưới là trung vị ba lượt trên một triệu hàng. RSS là số đo cực đại lấy mẫu trong một lượt.

| Đợt đo | pandas ETL | Spark ETL | pandas RSS | Spark RSS |
|---|---:|---:|---:|---:|
| Số liệu nhóm ngày 10/11, dùng trong slide 14 | 0,431 giây | 4,423 giây | 279,9 MiB | 678,0 MiB |
| Chạy lại ngày 03/12 sau khi sửa bộ đo | 0,521 giây | 6,241 giây | 268,8 MiB | 681,4 MiB |

Hai đợt cho cùng thứ tự trên máy được thử. Thời gian và RSS phụ thuộc máy, JVM, tải hệ thống và chu kỳ lấy mẫu. Spark chạy local[2]. Thí nghiệm hiện tại chưa cho biết điểm mà Spark sẽ nhanh hơn pandas trên cụm nhiều máy. Số đo từng lượt và môi trường ngày 03/12 được lưu trong thư mục verification cùng biên bản tái lập và kết quả kiểm thử.

## 6. Việc nhóm cần xác nhận trước khi nộp

- Điền trường, lớp, giảng viên, tên và mã sinh viên bốn thành viên trên bìa Word, rồi xuất lại PDF nếu thầy yêu cầu bìa cá nhân hóa.
- Dùng PowerPoint và PDF trong thư mục slides của bản này. Link Canva cũ được ghi nhận là bản lưu trước lần rà soát.
- Khi bảo vệ, có thể mở bảng predictions.csv ở 08:00 ngày 01/10/2018, chỉ ra số thực và dự báo, rồi chuyển sang slide 14 để giải thích vì sao một triệu hàng lặp chỉ dùng để đo hiệu năng.
