# Báo cáo phần người 4: phân tích batch, slide, demo

Môn IT4931, nhóm Climate Monitoring. Cập nhật 28/12/2026. Nhánh `feature/person4-batch-views`.

## Kết quả chính

- `processing/batch/views.py` tính lại 4 bảng tổng hợp từ **6.564.816 bản ghi hợp lệ trong 185 giây** (Spark `local[6]` trong Docker, một máy).
- Kết quả khớp với phép tính độc lập bằng Python, không dùng Spark: 315 dòng xếp hạng, 148 dòng quy luật, 6.408 độ lệch nhiệt độ, 0 sai khác.
- Đọc từ JSONL hoặc từ Parquet curated của người 1 cho cùng kết quả (thử với Hà Nội, 35.088 bản ghi, trên đĩa máy, chưa thử trên HDFS).

## Dữ liệu đã dùng

File `climate_history_2017_2025.jsonl` của người 2 (Open-Meteo, theo giờ, 63 tỉnh, 6,2 GB), xuất từ Kafka. SHA-256 và số bản ghi khớp với manifest đi kèm.

| Mục | Giá trị |
| --- | --- |
| Bản ghi thô | 6.569.352 (thời tiết 4.680.864, không khí 1.888.488) |
| Bị loại | 4.536, là 63 tỉnh × 72 giờ (1–3/8/2022) không có số liệu không khí |
| Trùng lặp | 0 |
| Không khí | 4/8/2022 đến 31/12/2025, đủ 63 tỉnh |
| Thời tiết | 2018 đến 2025 đủ 63 tỉnh; năm 2017 chỉ có 30 tỉnh |

## Phát hiện

**1. Quanh Hà Nội, không khí vượt ngưỡng gần như cả năm.** Mức so sánh là trung bình ngày 15 µg/m³ (khuyến nghị 24 giờ của WHO). Tính chung cả nước, 62% số ngày vượt mức này.

| Hạng | Tỉnh | PM2.5 trung bình (µg/m³) | Ngày vượt ngưỡng |
| --- | --- | --- | --- |
| 1 | Phú Thọ, Vĩnh Phúc | 48,7 | 1.232/1.245 |
| 3 | Hưng Yên | 46,9 | 1.232/1.245 |
| 4 | Hà Nội, Bắc Ninh, Bắc Giang | 44,5 | 1.218/1.245 |
| 7 | Hà Nam, Nam Định, Ninh Bình | 40,9 | 1.209/1.245 |
| 10 | Hải Dương | 37,8 | 1.204/1.245 |
| 63 | Lâm Đồng | 8,5 | 109/1.245 |

Năm 2022 chỉ có từ tháng 8, nên các tháng cuối năm được tính nhiều hơn. Nếu chỉ lấy ba năm đủ 2023–2025, thứ hạng top 10 không đổi (Hà Nội 45,0). Trung vị ngày của Hà Nội là 39,8, nên kết luận không phụ thuộc vào vài đợt đột biến.

**2. PM2.5 cao nhất về đêm.** Trung bình cả nước 27,8 lúc 22 giờ, thấp nhất 19,7 lúc 11 giờ.

**3. Lặng gió đi cùng PM2.5 cao, mưa to đi cùng PM2.5 thấp.** So với cùng tỉnh, cùng tháng, cùng giờ: gió dưới 1 m/s cao hơn 3,5; gió từ 5 m/s thấp hơn 3,4 (riêng miền Bắc thấp hơn 10,4); mưa từ 2,5 mm/giờ thấp hơn 3,0 µg/m³. Miền Trung gần như không thấy quy luật gió. Đây là mối liên hệ, chưa chứng minh nguyên nhân.

**4. Tháng 4/2024 nóng bất thường.** Trung bình 63 tỉnh cao hơn trung bình tháng 4 của các năm có dữ liệu 2,5 °C, riêng miền Bắc 3,1 °C. Đây là mức lệch dương lớn nhất trong các tháng đủ 63 tỉnh. Mốc so sánh chỉ có 8–9 năm, không phải chuẩn khí hậu 30 năm.

## Phải nói rõ khi trình bày

- **63 tỉnh nhưng chỉ có 54 chuỗi PM2.5 khác nhau.** Mô hình không khí có lưới thô, nhiều tỉnh liền kề chung một ô: Hà Nội–Bắc Ninh–Bắc Giang; Hà Nam–Nam Định–Ninh Bình; Bình Dương–Đồng Nai–TP.HCM; Bến Tre–Long An–Tiền Giang; Phú Thọ–Vĩnh Phúc. Các tỉnh này được xếp đồng hạng. Thời tiết không bị, đủ 63 chuỗi.
- **Đừng nói "2025 ô nhiễm hơn 2024".** Trung bình cả nước tăng từ 21,4 lên 28,3, miền Bắc từ 29,2 lên 37,6, nhưng chưa loại trừ được khả năng mô hình thay phiên bản.
- **Bỏ năm 2017 khi tính nhiệt độ trung bình cả nước**, vì chỉ có 30 tỉnh.
- **PM2.5 theo giờ có 36 giá trị trên 500 µg/m³**, cao nhất 791,6. Người 2 ghi nhận chúng đều trong năm 2023, cao nhất ở Quảng Ninh đầu tháng 2.
- "Miền" chia theo vĩ độ trong code (từ 18° trở lên là Bắc), nên không trùng cách chia thông thường.

## Khác với tài liệu phân công

1. **Thêm collection thứ tư, `batch_patterns`**, cho PM2.5 theo giờ, mùa, gió, mưa. Ba bảng đã thống nhất giữ nguyên tên.
2. **Gộp theo giờ trước khi gộp theo ngày**, vì luồng realtime có thể có nhiều bản ghi trong một giờ.
3. **Không gọi `transform_export_rows`**, chỉ dùng `build_feature_frame` như `raw_to_curated.py`. Hàm kia tính thêm nhiều cửa sổ mà các bảng này không cần.
4. **Loại `pm2_5` của AQICN ngay trong views**, nên số đúng cả trước và sau khi người 2 sửa `streaming_flow.py`.
5. **Bỏ bản ghi có giờ sự kiện vượt giờ Kafka hơn 1 giờ**, cùng quy tắc với `alerts_flow.py`. Nhờ vậy các bản ghi cũ bị lệch 7 tiếng mà người 3 phát hiện không lọt vào.

## Test

8 test mới (`processing/tests/test_views.py`) và 16 test có sẵn trong `processing/tests` đều đạt trong image Docker, sau khi ghép `main` ngày 28/12/2026.

## Nhóm cần làm khi ghép

1. **Người 2:** nếu tải thêm (33 tỉnh thiếu năm 2017, hoặc năm 2016) thì đặt file mới vào `exports\` rồi chạy lại batch.
2. **Người 1:** thử `--curated hdfs://namenode:8020/climate/curated` trên HDFS thật.
3. **Cả nhóm:** điền các chỗ trong ngoặc vuông trên slide.

Hướng dẫn chạy: `processing/README.md`, mục "Batch views". Kịch bản demo: [kich-ban-demo.md](kich-ban-demo.md).
