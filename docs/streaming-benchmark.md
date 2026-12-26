# Kafka và streaming: thiết kế, số đo, chịu lỗi

Phần việc của người 3. Đo ngày 27/12/2026. **Toàn bộ dữ liệu đo tải là dữ liệu giả lập.**

## Kafka key

Key là tên tỉnh viết thường (`hanoi`), đúng bằng `station_id` mà Spark tính ra. Không dùng `station_id` trong message thô: trường đó khác nhau theo nguồn (`open-meteo_hanoi`, mã trạm AQICN), nên một tỉnh sẽ có nhiều key.

Số tỉnh trên mỗi partition:

| Số partition | Key cũ `region_...` | Key mới theo tỉnh |
| --- | --- | --- |
| 3 | 7, 28, 28 | 18, 19, 26 |
| 6 | 7, 28, 28, 0, 0, 0 | 11, 12, 14, 7, 7, 12 |

Với 3 partition, partition nặng nhất chỉ giảm từ 28 xuống 26 tỉnh. Lợi ích chính là khi tăng partition: key cũ chỉ có 3 giá trị nên từ partition thứ tư trở đi luôn trống.

Đã kiểm tra bằng collector thật (Open-Meteo, 63 tỉnh × 2 topic): 126/126 message đúng key, mỗi tỉnh chỉ nằm trên một partition.

## Cảnh báo theo cửa sổ

`processing/streaming/alerts_flow.py`: trung bình US AQI theo tỉnh và nguồn, cửa sổ 3 giờ trượt 1 giờ, watermark 2 giờ, ngưỡng 100, ghi vào `realtime_alerts`.

| Tình huống | Cách xử lý |
| --- | --- |
| Trung bình tụt lại dưới ngưỡng | Document đổi từ `active` sang `resolved`. Nếu chỉ lọc `aqi_avg > 100` thì cảnh báo cũ sẽ nằm lại mãi |
| Bản ghi bị gửi lặp | Chỉ tính một lần |
| Bản ghi đến muộn hơn watermark | Bỏ, cửa sổ đã đóng không đổi |
| Giờ sự kiện vượt giờ Kafka hơn 1 giờ | Bỏ, vì một bản ghi như vậy đẩy watermark qua dữ liệu thật |
| OpenWeatherMap | Loại, vì nguồn này dùng thang 1–5 chứ không phải US AQI |

Lần chạy thật lúc 05:03 ngày 27/12 (giờ Việt Nam) tạo cảnh báo cho 5 tỉnh: Phú Thọ và Vĩnh Phúc (104), Hà Nam, Nam Định và Ninh Bình (101). Đây đúng là 5 tỉnh có AQI trên 100 trong dữ liệu Open-Meteo lúc đó (dữ liệu mô hình, mỗi tỉnh mới có một bản ghi).

## Cách đo

- Máy: Ryzen 7 5800HS (8 nhân, 16 luồng), 23 GB RAM, Windows 11, đang mở các ứng dụng khác.
- Kafka 3.5.0 (1 broker, chế độ ZooKeeper), MongoDB 7.0.14, Spark 3.5.1 `local[6]`. Chạy trực tiếp trên Windows, **không phải Docker**.
- Topic và collection riêng cho từng lượt, database `climate_benchmark`.
- Độ trễ = lúc micro-batch ghi xong MongoDB trừ timestamp của message trong Kafka. Tính sau khi chạy, từ checkpoint của Spark, nên không làm chậm pipeline. Bỏ 1.260 bản ghi khởi động.
- Lag gồm cả bản ghi đang nằm trong lô đang xử lý.

**Thay đổi so với code thật:** Spark trên Windows phải khởi động lại tiến trình Python cho UDF `canonical_city` ở mỗi lô, tốn khoảng 4,7 giây cố định (ghi MongoDB chỉ khoảng 0,15 giây mỗi collection). Các bảng dưới dùng `--jvm-city-lookup`, thay UDF bằng bảng tra có cùng kết quả. Riêng một dòng ghi rõ dùng code thật.

## Tốc độ gửi cố định

40 giây mỗi lượt, 3 partition mỗi topic, hai lượt mỗi mức (ghi dạng lượt 1 / lượt 2).

| Tốc độ gửi | Độ trễ p50 (giây) | Độ trễ p95 (giây) | Lag lớn nhất (bản ghi) |
| --- | --- | --- | --- |
| 100 msg/s | 0,99 / 1,01 | 1,47 / 1,53 | 189 / 188 |
| 1.000 msg/s | 0,89 / 0,89 | 1,60 / 1,56 | 2.005 / 1.992 |
| 5.000 msg/s | 1,40 / 1,38 | 2,91 / 2,54 | 19.533 / 15.766 |
| 1.000 msg/s, UDF Python (code thật, 1 lượt) | 10,98 | 14,05 | 15.157 |

Ở cả ba mức, hệ thống xử lý hết phần còn lại trong khoảng 1–2 giây sau khi ngừng gửi, và số document bằng đúng số bản ghi gửi. Luồng thật chỉ khoảng 126 bản ghi mỗi giờ.

## 1 so với 3 partition

Nạp sẵn 120.000 bản ghi rồi cho Spark xử lý, 20.000 bản ghi mỗi lô, không tính lô đầu. Ba lượt xen kẽ.

| Partition mỗi topic | Ba lượt (bản ghi/giây) | Trung bình |
| --- | --- | --- |
| 1 | 5.420, 5.222, 5.256 | 5.299 |
| 3 | 7.100, 7.005, 6.617 | 6.907 |

3 partition nhanh hơn khoảng 1,3 lần, không phải 3 lần: broker, Spark và MongoDB cùng chia một máy.

## Tắt Spark giữa chừng

Tiến trình Spark bị kill cứng khi một lô mới ghi xong một phần (`realtime_observations` có nhiều document hơn `climate_observations`). Dữ liệu vẫn được gửi trong lúc Spark tắt, khoảng 2% bản ghi gửi lặp. Kết quả được so với phép tính độc lập bằng Python thuần.

| | Lượt 1: 1.500 msg/s, code thật | Lượt 2: 3.000 msg/s, bảng tra |
| --- | --- | --- |
| Lúc kill: collection thứ nhất / thứ hai | 13.593 / 1.270 | 40.103 / 38.430 |
| Message gửi (gồm gửi lặp) | 70.110 | 123.660 |
| Bản ghi khác nhau | 68.760 | 121.260 |
| Document sau khi bật lại, mỗi collection | 68.760 | 121.260 |
| Mất / thừa / sai giá trị | 0 / 0 / 0 | 0 / 0 / 0 |
| Cảnh báo `active` (đúng / kỳ vọng) | 6.320 / 6.320 | 11.009 / 11.009 |

Cơ chế: offset của lô được ghi vào checkpoint trước khi xử lý, nên lô dở được chạy lại với đúng các offset đó; `_id` cố định và ghi kiểu upsert nên chạy lại không sinh bản trùng.

## Giới hạn

- Một máy, một broker, replication 1. Không suy ra năng lực khi chạy cụm.
- Chưa đo trong Docker. Service `alerts` mới kiểm tra cú pháp Compose, chưa chạy bằng container.
- Trong hai lần đo 5.000 msg/s và một lần chạy `streaming_flow`, Spark treo ngay lúc khởi tạo, trước khi xử lý dữ liệu; chạy lại thì bình thường. Chưa rõ nguyên nhân. Các lượt hỏng này không có số đo nên không nằm trong bảng.
- Kịch bản tắt Spark chưa bao gồm tắt Kafka hoặc MongoDB.

## Chạy lại

```powershell
python -m processing.benchmarks.run_streaming_benchmark rate --rate 1000 --seconds 40
python -m processing.benchmarks.run_streaming_benchmark drain --partitions 1
python -m processing.benchmarks.run_streaming_benchmark drain --partitions 3
python -m processing.benchmarks.run_streaming_benchmark recovery --rate 1500 --seconds 45
```

Thêm `--jvm-city-lookup` để có điều kiện như trong bảng. Nếu Kafka chạy trực tiếp trên Windows, thêm `--keep-topics`. Báo cáo JSON của từng lượt nằm ở `logs/benchmarks/`.
