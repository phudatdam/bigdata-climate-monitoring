# Báo cáo phần người 3: Kafka, streaming, tải cao

Môn IT4931, nhóm Climate Monitoring. Cập nhật 27/12/2026. Nhánh `feature/person3-kafka-streaming`.

## Kết quả chính

- Pipeline Kafka → Spark → MongoDB theo kịp **5.000 msg/giây** trên một máy, độ trễ p95 dưới 3 giây.
- Kill Spark khi đang ghi dở một lô, hai lần: **không mất, không trùng** bản ghi nào.
- Cảnh báo AQI theo cửa sổ thời gian đã chạy với dữ liệu Open-Meteo thật và ghi vào `realtime_alerts`.

Dữ liệu đo tải là dữ liệu giả lập, đo trực tiếp trên Windows, chưa đo trong Docker. Phương pháp và số liệu đầy đủ: [streaming-benchmark.md](streaming-benchmark.md).

## Đối chiếu với phân công

| Việc được giao | Trạng thái | Ở đâu |
| --- | --- | --- |
| Đổi Kafka key trong collector | Xong, 8/8 collector | `Ingestion/utils/partitioning.py` |
| Viết `alerts_flow.py` | Xong | `processing/streaming/alerts_flow.py` |
| Thêm service `alerts` | Đã thêm, **chưa chạy trong Docker** | `processing/docker-compose.yaml` |
| Phát lại 100, 1.000, 5.000 msg/giây vào `climate_benchmark` | Xong | `processing/benchmarks/run_streaming_benchmark.py` |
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

Ngoài ra đã sửa một lỗi có sẵn: `air_stream_collector.py` lấy giờ Việt Nam nhưng được hiểu là UTC, nên giờ sự kiện sớm hơn thực tế 7 tiếng.

## Số đo để đưa lên slide

| Tốc độ gửi | Độ trễ p50 | Độ trễ p95 | Lag lớn nhất (bản ghi) |
| --- | --- | --- | --- |
| 100 msg/s | 1,0 giây | 1,5 giây | 189 |
| 1.000 msg/s | 0,9 giây | 1,6 giây | 2.005 |
| 5.000 msg/s | 1,4 giây | 2,9 giây | 19.533 |

Mỗi mức chạy hai lượt; bảng ghi giá trị xấu hơn của hai lượt.

| So sánh | Kết quả |
| --- | --- |
| 1 partition | 5.299 bản ghi/giây |
| 3 partition | 6.907 bản ghi/giây, nhanh hơn khoảng 1,3 lần |

| Thử tắt Spark | Lượt 1 | Lượt 2 |
| --- | --- | --- |
| Bản ghi khác nhau đã gửi | 68.760 | 121.260 |
| Mất / thừa / sai giá trị | 0 / 0 / 0 | 0 / 0 / 0 |
| Cảnh báo đúng / kỳ vọng | 6.320 / 6.320 | 11.009 / 11.009 |

**Phải nói rõ khi trình bày:** hai bảng đầu và lượt 2 dùng bảng tra của Spark thay cho UDF Python tìm tên tỉnh. Với UDF gốc trên Windows, p50 ở 1.000 msg/s là 11 giây, vì mỗi lô phải khởi động lại tiến trình Python. Lượt 1 dùng code gốc.

## Trả lời câu hỏi thường gặp

**Dữ liệu đến muộn thì sao?** Watermark 2 giờ theo giờ sự kiện. Trong khoảng đó cửa sổ được tính lại; muộn hơn thì bỏ, chỉ ảnh hưởng cảnh báo, bản ghi quan trắc vẫn được lưu.

**Spark chết giữa chừng thì sao?** Offset của lô được ghi vào checkpoint trước khi xử lý, nên lô dở được chạy lại đúng các offset đó. `_id` cố định và ghi kiểu upsert nên không sinh bản trùng.

**Vì sao 3 partition?** Spark đọc song song theo partition. Đo được nhanh hơn 1,3 lần so với 1 partition; không đạt 3 lần vì Kafka, Spark và MongoDB chung một máy.

**Vì sao key theo tỉnh?** Bản ghi của một tỉnh luôn vào cùng partition nên giữ được thứ tự. Key theo miền chỉ có 3 giá trị, nên có tăng lên 6 partition thì 3 partition vẫn trống.

## Test

- Test mới của phần này: 3 test cảnh báo, 5 test key, 1 test múi giờ, đều đạt.
- 13 test Spark có sẵn đều đạt khi chạy ở múi giờ UTC. Ở múi giờ Việt Nam, 5 test lỗi vì so sánh giờ địa phương.
- `test_export_expands_comma_separated_topics` lỗi từ trước, chưa sửa.

## Nhóm cần làm khi ghép

1. **Người 2:** lấy nhánh này trước khi nạp dữ liệu lịch sử, vì message đã nạp giữ nguyên key cũ. Khi tách `pm2_5`, test cũ đang đòi AQICN có `pm2_5 = 42` sẽ lỗi và cần sửa theo.
2. **Người 1:** chạy thử service `alerts` trên máy demo:

```powershell
docker compose -f processing\docker-compose.yaml up -d --build alerts
```

3. **Ai từng chạy `air_stream_collector.py`:** xoá `air_stream_checkpoint.json`, nếu không collector bỏ qua dữ liệu mới trong khoảng 7 giờ.

## Giới hạn

- Một máy, một Kafka broker, replication 1. Chưa thử tắt Kafka hoặc MongoDB.
- Trên máy đo, Spark có 3 lần treo lúc khởi tạo, trước khi xử lý dữ liệu; chạy lại thì được. Chưa rõ nguyên nhân.
