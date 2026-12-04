# Tra 24 slide Seoul Bike trên Google Colab

[Mở notebook của nhóm](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb)

Dùng phiên CPU và chọn Runtime → Run all. Notebook có sẵn mã nguồn, CSV và bảng đối chiếu. Chọn mục [Tra mã nguồn](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulSourceLookup) để mở một tệp nguyên vẹn. Dòng mã trong bảng tính từ đầu mỗi ô.

| Người | Slide | Ô Colab | Dòng mã | Điểm cần chỉ |
|---|---|---|---|---|
| 1 | 1 | [C00](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC00Code) | 6–9 | Lấy đúng bản dự án và chuẩn bị môi trường CPU. |
| 1 | 2 | [C01](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC01Code) | 2–7 | Tra tên người và khoảng slide. |
| 1 | 3 | [C02](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC02Code) | 2–7 | Chỉ checksum, dòng kích thước và ba cột Date, Hour, Rented Bike Count. |
| 1 | 4 | [C03](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC03Code) | 2–5 | Nhìn kết quả tổng, giờ cực đại và bảng tổng hợp tháng. |
| 1 | 5 | [C04](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC04Code) | 6–8 | Chỉ vào đoạn đếm mốc riêng và bốn cột kiểm tra trong bảng. Ô C08 là bước ghi Parquet tiếp theo. |
| 1 | 6 | [C05](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC05Code) | 2–4 | So size và sum trước, sau đó chỉ vào mean của hai nhóm lúc 08:00. |
| 1 | 7 | [C06](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC06Code) | 5–9 | Đọc số giờ độ ẩm bằng 0. Chạy thử bỏ đúng một giờ trên bản sao và xem lý do kiểm tra từ chối. |
| 1 | 8 | [C07](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC07Code) | 2–7 | Đọc các cột lag_1, lag_24, mean_6 ở 08:00, rồi so với sáu giờ lịch sử. |
| 2 | 9 | [C08](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC08Code) | 4–8 | Chạy cả ô để tạo ba bảng ghi/đọc thật. Trong phần in Physical Plan, tìm FileScan, partial_sum, Exchange hashpartitioning rồi HashAggregate cuối. |
| 2 | 10 | [C09](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC09Code) | 5–9 | Chỉ rowsBetween(-size, -1) trong mã hiển thị rồi so các timestamp và 21 cột giữa hai cách tính. |
| 2 | 11 | [C10](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC10Code) | 3–7 | Đọc hết một hàng từ mốc kết thúc học đến mốc bắt đầu và kết thúc kiểm chứng. |
| 2 | 12 | [C11](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC11Code) | 3–6 | Tìm row_id 8.760 trong bảng, rồi tìm Range và BroadcastHashJoin trong kế hoạch bên dưới. |
| 3 | 13 | [C12](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC12Code) | 6–8 | Chỉ dòng 2018-06 và lấy total chia cho rows. Đọc SQL in ngay trên bảng. |
| 3 | 14 | [C13](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC13Code) | 10–13 | Đặt VIEW_ROWS=8760, MONTH="2018-10" và chạy lại C13. Tìm PartitionFilters, ReadSchema rồi đọc bảng 24 dòng. |
| 3 | 15 | [C14](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC14Code) | 4–6 | Đọc mã gốc được in ra và tìm collect, elapsed. Chỉ ra lý do cần tính đến lúc 24 nhóm đã trả về. |
| 3 | 16 | [C15](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC15Code) | 8–13 | Đọc bảng tham chiếu. Muốn đo lại, đổi BENCHMARK_LIVE=True ngay ở C15 và chạy lại riêng ô này. |
| 3 | 17 | [C16](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC16Code) | 3–8 | Xem phép so từng khóa, ba đại lượng rồi chỉ tổng kiểm tra ở cuối ô. |
| 3 | 18 | [C17](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC17Code) | 28–31 | Chỉ dòng lấy mô hình có MAE kiểm chứng nhỏ nhất. So kết quả tập chấm với mốc dự báo bằng giờ trước. |
| 4 | 19 | [C18](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC18Code) | 2–5 | So hai điểm trên đường tháng 1 và tháng 6 ở cùng 18:00. |
| 4 | 20 | [C19](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC19Code) | 2–9 | Đọc số quan sát cùng MAE ở cả hai dòng để tránh kết luận chỉ từ trung bình toàn tập. |
| 4 | 21 | [C20](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC20Code) | 29–34 | Để HISTORY_CSV rỗng, đặt TARGET="2018-10-03 00:00" rồi chạy lại ô. Đọc giờ lịch sử cuối, dự báo và số thực tế. |
| 4 | 22 | [C21](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC21Code) | 3–6 | So hai bảng có nhãn vừa ghi và lần gốc. Đọc số tệp, dung lượng và số tệp tháng 10. |
| 4 | 23 | [C22](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC22Code) | 2–4 | Đọc ba điều kiện kiểm tra ở đầu, sau đó mở thư mục được in ở cuối nếu muốn xem CSV. |
| 4 | 24 | [C23](https://colab.research.google.com/github/dovantohhieu/SeoulBike-BigData/blob/main/notebooks/Seoul_Bike_Colab.ipynb#scrollTo=seoulC23Code) | 2–4 | Chỉ DOI, checksum và phiên bản mã. Mở Files để lấy ZIP kết quả sau khi chạy hết. |

Mặc định C08 chạy ETL đủ ba quy mô và C17 huấn luyện bốn mô hình. C15 hiển thị số đo gốc 03/12/2026. Đổi BENCHMARK_LIVE=True ở C15 để chạy 18 lượt mới. C13 đổi tháng và quy mô, C20 đổi giờ dự báo hoặc nhập đường dẫn CSV lịch sử. C23 xuất các kết quả thành ZIP.
