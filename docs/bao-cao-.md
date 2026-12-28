# Báo cáo phần người 3: Kafka, streaming, tải cao

Môn IT4931, nhóm Climate Monitoring. Cập nhật 27/12/2026. Nhánh `feature/person3-kafka-streaming`.

## Kết quả chính

- Pipeline Kafka → Spark → MongoDB theo kịp **5.000 msg/giây** trên một máy, độ trễ p95 khoảng 1,6 giây.
- Kill Spark khi đang ghi dở một lô, hai lần: **không mất, không trùng** bản ghi nào.
- Service `alerts` **đã chạy bằng container** với dữ liệu Open-Meteo thật và ghi đúng vào `realtime_alerts`.

Mọi số đo dưới đây lấy trong Docker, dùng code thật. Dữ liệu đo tải là dữ liệu giả lập. Phương pháp và số liệu đầy đủ: [streaming-benchmark.md](streaming-benchmark.md).

## Đối chiếu với phân công

| Việc được giao | Trạng thái | Ở đâu |
| --- | --- | --- |
| Đổi Kafka key trong collector | Xong, 8/8 collector | `Ingestion/utils/partitioning.py` |
| Viết `alerts_flow.py` | Xong | `processing/streaming/alerts_flow.py` |
| Thêm service `alerts` | Xong, đã chạy bằng container | `processing/docker-compose.yaml` |
| Phát lại 100, 1.000, 5.000 msg/giây vào `climate_benchmark` | Xong | service `streaming-benchmark`, mã ở `processing/benchmarks/run_streaming_benchmark.py` |
| Đo throughput, lag, p50/p95; so 1 với 3 partition | Xong | [streaming-benchmark.md](streaming-benchmark.md) |
| Tắt Spark rồi bật lại, kiểm tra mất và trùng | Xong, 2 lượt đều đạt | chế độ `recovery` của bộ đo |

## Kiến trúc phần streaming

```
Collector ──key = tên tỉnh──> Kafka (3 partition mỗi topic)
                                │
              ┌─────────────────┴──────────────────┐
              ▼                                    ▼
      streaming_flow.py                     alerts_flow.py
      từng bản ghi                          cửa sổ 3 giờ, trượt 1 giờ, watermark 2 giờ
              │                                    │
              ▼                                    ▼
   realtime_observations                    realtime_alerts
   climate_observations                     active / resolved
```

Hai query chạy độc lập, mỗi query có checkpoint riêng, nên một bên hỏng không kéo bên kia.

## Ba chỗ làm khác tài liệu phân công

1. **Key không lấy từ `station_id` thô.** Trường này khác nhau theo nguồn (`open-meteo_hanoi`, mã trạm AQICN). Key dùng tên tỉnh viết thường, đúng bằng `station_id` sau khi Spark chuẩn hoá.
2. **Cảnh báo có thêm trạng thái `resolved`.** Khung mẫu chỉ giữ cửa sổ có trung bình trên 100. Khi trung bình giảm xuống, cửa sổ đó không được ghi nữa và cảnh báo cũ nằm lại mãi.
3. **Lọc thêm đầu vào của cảnh báo.** Bỏ bản ghi gửi lặp, bỏ giờ sự kiện ở tương lai (làm hỏng watermark), và loại OpenWeatherMap vì nguồn này dùng thang 1–5 chứ không phải US AQI.

Ngoài ra đã sửa một lỗi có sẵn: `air_stream_collector.py` lấy giờ Việt Nam nhưng được hiểu là UTC, nên giờ sự kiện bị ghi vượt lên trước thực tế 7 tiếng (nằm ở tương lai).

## Chạy `alerts` bằng container

Chạy lúc 15:33 ngày 27/12/2026, dùng đúng các file Compose của repo: Kafka, MongoDB, `processor` và `alerts`.

| Kiểm tra | Kết quả |
| --- | --- |
| Collector gửi 63 tỉnh × 2 topic | 126 document trong mỗi collection quan trắc |
| Tỉnh có AQI trên 100 trong dữ liệu | Yên Bái 119, Phú Thọ 104, Vĩnh Phúc 104 |
| Tỉnh có cảnh báo | Đúng 3 tỉnh trên; 9 document vì mỗi bản ghi thuộc 3 cửa sổ |
| Kill container, gửi lặp 63 bản ghi AQI, bật lại | Chạy tiếp từ checkpoint (lô 54 → 55), vẫn 9 cảnh báo, không bản ghi nào bị tính hai lần |

## Số đo để đưa lên slide

| Tốc độ gửi | Độ trễ p50 | Độ trễ p95 | Lag lớn nhất (bản ghi) |
| --- | --- | --- | --- |
| 100 msg/s | 0,9 giây | 1,2 giây | 148 |
| 1.000 msg/s | 1,0 giây | 1,4 giây | 1.675 |
| 5.000 msg/s | 1,1 giây | 1,6 giây | 11.084 |

Mỗi mức chạy hai lượt; bảng ghi giá trị xấu hơn của hai lượt.

| So sánh | Kết quả |
| --- | --- |
| 1 partition | 9.616 bản ghi/giây |
| 3 partition | 11.822 bản ghi/giây, nhanh hơn khoảng 1,2 lần |

| Thử tắt Spark | Lượt 1 | Lượt 2 |
| --- | --- | --- |
| Bản ghi khác nhau đã gửi | 68.760 | 121.260 |
| Mất / thừa / sai giá trị | 0 / 0 / 0 | 0 / 0 / 0 |
| Cảnh báo đúng / kỳ vọng | 6.320 / 6.320 | 11.009 / 11.009 |

**Phải nói rõ khi trình bày:** đây là dữ liệu giả lập trên một máy, một broker. Luồng thật chỉ khoảng 126 bản ghi mỗi giờ.

Trước đó nhóm đo thẳng trên Windows, code thật ở 1.000 msg/s có p50 là 11 giây. Nguyên nhân là Spark trên Windows phải khởi động lại tiến trình Python ở mỗi lô. Trong Docker (Linux) không có vấn đề này, nên khi demo hãy chạy bằng Docker.

## Trả lời câu hỏi thường gặp

**Dữ liệu đến muộn thì sao?** Watermark 2 giờ theo giờ sự kiện. Trong khoảng đó cửa sổ được tính lại; muộn hơn thì bỏ, chỉ ảnh hưởng cảnh báo, bản ghi quan trắc vẫn được lưu.

**Spark chết giữa chừng thì sao?** Offset của lô được ghi vào checkpoint trước khi xử lý, nên lô dở được chạy lại đúng các offset đó. `_id` cố định và ghi kiểu upsert nên không sinh bản trùng.

**Vì sao 3 partition?** Spark đọc song song theo partition. Đo được nhanh hơn khoảng 1,2 lần so với 1 partition; không đạt 3 lần vì Kafka, Spark và MongoDB chung một máy.

**Vì sao key theo tỉnh?** Bản ghi của một tỉnh luôn vào cùng partition nên giữ được thứ tự. Key theo miền chỉ có 3 giá trị, nên có tăng lên 6 partition thì 3 partition vẫn trống.

## Test

- Test mới của phần này: 3 test cảnh báo, 5 test key, 1 test múi giờ, đều đạt.
- Trong image Docker, cả 16 test Spark đều đạt (13 test có sẵn và 3 test cảnh báo). Chạy ngoài Docker ở múi giờ Việt Nam thì 5 test có sẵn lỗi vì so sánh giờ địa phương.
- `test_export_expands_comma_separated_topics` lỗi từ trước, chưa sửa.

## Nhóm cần làm khi ghép

1. **Người 2:** lấy nhánh này trước khi nạp dữ liệu lịch sử, vì message đã nạp giữ nguyên key cũ. Khi tách `pm2_5`, test cũ đang đòi AQICN có `pm2_5 = 42` sẽ lỗi và cần sửa theo.
2. **Người 1:** bật service `alerts` trên máy demo, sau khi Kafka và MongoDB đã chạy:

```powershell
docker compose -f processing\docker-compose.yaml up -d --build alerts
```

3. **Ai từng chạy `air_stream_collector.py`:** xoá `air_stream_checkpoint.json`, nếu không collector bỏ qua dữ liệu mới trong khoảng 7 giờ.

## Giới hạn

- Một máy, một Kafka broker, replication 1. Chưa thử tắt Kafka hoặc MongoDB.
- Khi chạy thẳng trên Windows, Spark có 3 lần treo lúc khởi tạo, chưa rõ nguyên nhân. Chưa gặp lại trong 12 lượt đo bằng Docker.
