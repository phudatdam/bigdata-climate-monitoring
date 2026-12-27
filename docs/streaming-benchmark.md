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

### Chạy bằng container

Lúc 15:33 ngày 27/12 (giờ Việt Nam), `processor` và `alerts` chạy bằng container, collector lấy dữ liệu Open-Meteo thật:

- 126 message vào Kafka, 126 document trong mỗi collection quan trắc.
- Dữ liệu có 3 tỉnh AQI trên 100: Yên Bái (119), Phú Thọ và Vĩnh Phúc (104). `realtime_alerts` có đúng 3 tỉnh đó, 9 document (mỗi bản ghi thuộc 3 cửa sổ).
- Kill container `alerts`, gửi lặp 63 bản ghi AQI rồi bật lại: query chạy tiếp từ checkpoint (lô 54 → 55), vẫn 9 document, không cửa sổ nào đếm trùng.

Đây là dữ liệu mô hình, mỗi tỉnh mới có một bản ghi nên trung bình cửa sổ bằng chính giá trị đó.

## Cách đo

- Máy: Ryzen 7 5800HS (8 nhân, 16 luồng), 23 GB RAM, Windows 11, đang mở các ứng dụng khác.
- Docker Desktop 4.103 (WSL2), container được dùng 16 CPU và 11,4 GB RAM. Kafka `cp-kafka:7.5.0` (1 broker, KRaft), MongoDB 7.0, Spark 3.5.1 `local[6]` trong image của `processing`.
- Khi đo chỉ bật Kafka, MongoDB và container đo. Các lượt chạy lần lượt.
- Topic và collection riêng cho từng lượt, database `climate_benchmark`.
- Độ trễ = lúc micro-batch ghi xong MongoDB trừ timestamp của message trong Kafka. Tính sau khi chạy, từ checkpoint của Spark, nên không làm chậm pipeline. Bỏ 1.260 bản ghi khởi động.
- Lag gồm cả bản ghi đang nằm trong lô đang xử lý.

**Dùng code thật:** phần đọc message, UDF Python tìm tên tỉnh, tính cửa sổ và ghi MongoDB là các hàm của `streaming_flow` và `alerts_flow`. Khác với service thật ở bốn điểm: tên topic, database `climate_benchmark`, Spark dùng 6 luồng thay vì mọi luồng của máy, và checkpoint nằm trong ổ của container thay vì thư mục gắn từ Windows.

## Tốc độ gửi cố định

40 giây mỗi lượt, 3 partition mỗi topic, hai lượt mỗi mức (ghi dạng lượt 1 / lượt 2).

| Tốc độ gửi | Độ trễ p50 (giây) | Độ trễ p95 (giây) | Lag lớn nhất (bản ghi) |
| --- | --- | --- | --- |
| 100 msg/s | 0,90 / 0,90 | 1,21 / 1,23 | 143 / 148 |
| 1.000 msg/s | 0,96 / 0,94 | 1,35 / 1,32 | 1.579 / 1.675 |
| 5.000 msg/s | 1,10 / 1,11 | 1,56 / 1,54 | 11.084 / 10.196 |

Ở cả ba mức, hệ thống xử lý hết phần còn lại trong khoảng 1–1,5 giây sau khi ngừng gửi, và số document bằng đúng số bản ghi gửi. Luồng thật chỉ khoảng 126 bản ghi mỗi giờ.

## 1 so với 3 partition

Nạp sẵn 120.000 bản ghi rồi cho Spark xử lý, 20.000 bản ghi mỗi lô, không tính lô đầu. Hai lượt mỗi mức, xen kẽ.

| Partition mỗi topic | Hai lượt (bản ghi/giây) | Trung bình |
| --- | --- | --- |
| 1 | 9.496, 9.736 | 9.616 |
| 3 | 11.571, 12.073 | 11.822 |

3 partition nhanh hơn khoảng 1,2 lần, không phải 3 lần: broker, Spark và MongoDB cùng chia một máy.

## Tắt Spark giữa chừng

Tiến trình Spark bị kill cứng khi một lô mới ghi xong một phần (`realtime_observations` có nhiều document hơn `climate_observations`). Dữ liệu vẫn được gửi trong lúc Spark tắt, khoảng 2% bản ghi gửi lặp. Kết quả được so với phép tính độc lập bằng Python thuần.

| | Lượt 1: 1.500 msg/s | Lượt 2: 3.000 msg/s |
| --- | --- | --- |
| Lúc kill: collection thứ nhất / thứ hai | 22.085 / 19.964 | 37.218 / 36.413 |
| Message gửi (gồm gửi lặp) | 70.110 | 123.660 |
| Bản ghi khác nhau | 68.760 | 121.260 |
| Document sau khi bật lại, mỗi collection | 68.760 | 121.260 |
| Mất / thừa / sai giá trị | 0 / 0 / 0 | 0 / 0 / 0 |
| Cảnh báo `active` (đúng / kỳ vọng) | 6.320 / 6.320 | 11.009 / 11.009 |

Cơ chế: offset của lô được ghi vào checkpoint trước khi xử lý, nên lô dở được chạy lại với đúng các offset đó; `_id` cố định và ghi kiểu upsert nên chạy lại không sinh bản trùng.

## So với lần đo trên Windows

Lần đo đầu chạy thẳng trên Windows, không có Docker. Bảng ghi p50 / p95 (giây), lượt 1.

| Tốc độ gửi | Docker, code thật | Windows, code thật | Windows, bảng tra thay UDF |
| --- | --- | --- | --- |
| 100 msg/s | 0,90 / 1,21 | không đo | 0,99 / 1,47 |
| 1.000 msg/s | 0,96 / 1,35 | 10,98 / 14,05 | 0,89 / 1,60 |
| 5.000 msg/s | 1,10 / 1,56 | không đo | 1,40 / 2,91 |

Spark trên Windows khởi động lại tiến trình Python cho UDF `canonical_city` ở mỗi lô, tốn khoảng 4,7 giây. Trên Linux tiến trình này được giữ lại dùng tiếp. Hai lượt kill Spark trên Windows cũng không mất, không trùng.

## Giới hạn

- Một máy, một broker, replication 1. Không suy ra năng lực khi chạy cụm.
- Service thật đặt checkpoint trên thư mục gắn từ Windows, có thể chậm hơn số đo ở đây. Chưa đo riêng phần này.
- Khi chạy thẳng trên Windows, Spark treo lúc khởi tạo 3 lần, chưa rõ nguyên nhân. Các lượt hỏng không có số đo nên không nằm trong bảng. Chưa gặp lại trong 12 lượt đo bằng Docker.
- Kịch bản tắt Spark chưa bao gồm tắt Kafka hoặc MongoDB.

## Chạy lại

Kafka và MongoDB phải đang chạy (xem `processing/README.md`). Tắt `processor` và `alerts` trước khi đo.

```powershell
docker compose -f processing\docker-compose.yaml build streaming-benchmark
docker compose -f processing\docker-compose.yaml run --rm streaming-benchmark rate --rate 1000 --seconds 40
docker compose -f processing\docker-compose.yaml run --rm streaming-benchmark drain --partitions 1
docker compose -f processing\docker-compose.yaml run --rm streaming-benchmark drain --partitions 3
docker compose -f processing\docker-compose.yaml run --rm streaming-benchmark recovery --rate 1500 --seconds 45
```

Báo cáo JSON của từng lượt nằm ở `logs/benchmarks/`.
