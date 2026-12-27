# Báo cáo phần người 4: phân tích batch, slide, demo

Môn IT4931, nhóm Climate Monitoring. Cập nhật 27/12/2026. Nhánh `feature/person4-batch-views`.

## Kết quả chính

- `processing/batch/views.py` tính lại 4 bảng tổng hợp từ **2.210.544 bản ghi thật trong 76 giây** (Spark `local[6]` trong Docker, một máy).
- Kết quả khớp với phép tính độc lập bằng Python thuần: xếp hạng, số ngày vượt ngưỡng, quy luật theo giờ, mùa, gió, mưa và nhiệt độ bất thường.
- Đọc từ JSONL hoặc từ Parquet curated của người 1 cho cùng kết quả (thử với Hà Nội, 35.088 bản ghi, trên đĩa máy, chưa thử trên HDFS).

## Dữ liệu đã dùng

Máy này chưa có file của người 1 và người 2, nên phần này dùng một mẫu tải riêng: Open-Meteo, 63 tỉnh, theo giờ, năm 2024 và 2025, 1,3 GB JSON. Mẫu dùng đúng hàm tải, chuẩn hoá và kiểm tra của collector, nhưng ghi thẳng ra file, **không đi qua Kafka**. Khi có dữ liệu của người 2, chạy lại và cập nhật số trên slide.

## Phát hiện

**1. Quanh Hà Nội, không khí vượt ngưỡng gần như cả năm.** Mức so sánh là trung bình ngày 15 µg/m³ (khuyến nghị 24 giờ của WHO).

| Hạng | Tỉnh | PM2.5 trung bình (µg/m³) | Ngày vượt ngưỡng |
| --- | --- | --- | --- |
| 1 | Phú Thọ, Vĩnh Phúc | 51,1 | 721/730 |
| 3 | Hưng Yên | 49,7 | 725/730 |
| 4 | Hà Nội, Bắc Ninh, Bắc Giang | 46,0 | 716/730 |
| 7 | Hà Nam, Nam Định, Ninh Bình | 43,5 | 717/730 |
| 10 | Hải Dương | 38,5 | 705/730 |
| 63 | Lâm Đồng | 9,0 | 73/730 |

**2. PM2.5 cao nhất về đêm.** Trung bình cả nước 29,7 lúc 22 giờ, thấp nhất 19,7 lúc 11–12 giờ.

**3. Lặng gió đi cùng PM2.5 cao, mưa to đi cùng PM2.5 thấp.** So với cùng tỉnh, cùng tháng, cùng giờ: gió dưới 1 m/s cao hơn 4,0; gió từ 5 m/s thấp hơn 3,9 (riêng miền Bắc thấp hơn 11,3); mưa từ 2,5 mm/giờ thấp hơn 3,9 µg/m³. Đây là mối liên hệ, chưa chứng minh nguyên nhân.

## Phải nói rõ khi trình bày

- **63 tỉnh nhưng chỉ có 54 chuỗi PM2.5 khác nhau.** Mô hình không khí có lưới thô, nhiều tỉnh liền kề chung một ô: Hà Nội–Bắc Ninh–Bắc Giang; Hà Nam–Nam Định–Ninh Bình; Bình Dương–Đồng Nai–TP.HCM; Bến Tre–Long An–Tiền Giang; Phú Thọ–Vĩnh Phúc. Các tỉnh này được xếp đồng hạng. Thời tiết không bị, đủ 63 chuỗi.
- **Đừng nói "2025 ô nhiễm hơn 2024".** Trung bình miền Bắc tăng từ 29,2 lên 37,6, nhưng chưa loại trừ được khả năng mô hình thay phiên bản.
- **Nhiệt độ bất thường chưa dùng được làm phát hiện.** Với hai năm, hai độ lệch luôn đối xứng nhau. Cần dữ liệu từ 2016 của người 2.
- "Miền" chia theo vĩ độ trong code (từ 18° trở lên là Bắc), nên không trùng cách chia thông thường.

## Khác với tài liệu phân công

1. **Thêm collection thứ tư, `batch_patterns`**, cho PM2.5 theo giờ, mùa, gió, mưa. Ba bảng đã thống nhất giữ nguyên tên.
2. **Gộp theo giờ trước khi gộp theo ngày**, vì luồng realtime có thể có nhiều bản ghi trong một giờ.
3. **Không gọi `transform_export_rows`**, chỉ dùng `build_feature_frame` như `raw_to_curated.py`. Hàm kia tính thêm nhiều cửa sổ mà các bảng này không cần.
4. **Loại `pm2_5` của AQICN ngay trong views**, nên số đúng cả trước và sau khi người 2 sửa `streaming_flow.py`.
5. **Bỏ bản ghi có giờ sự kiện vượt giờ Kafka hơn 1 giờ**, cùng quy tắc với `alerts_flow.py`. Nhờ vậy các bản ghi cũ bị lệch 7 tiếng mà người 3 phát hiện không lọt vào.

## Test

8 test mới (`processing/tests/test_views.py`) và 13 test Spark có sẵn đều đạt trong image Docker.

## Nhóm cần làm khi ghép

1. **Người 2:** giao file JSONL vào `exports\`, rồi chạy lại batch. Xoá hai file `sample_direct_openmeteo_*.jsonl` nếu đã có đủ năm 2024 và 2025.
2. **Người 1:** thử `--curated hdfs://namenode:8020/climate/curated` trên HDFS thật.
3. **Cả nhóm:** điền các chỗ trong ngoặc vuông trên slide.

Hướng dẫn chạy: `processing/README.md`, mục "Batch views". Kịch bản demo: [kich-ban-demo.md](kich-ban-demo.md).
