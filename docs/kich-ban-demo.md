# Kịch bản demo (khoảng 5 phút)

Một người nói, một người gõ lệnh. Chạy PowerShell ở thư mục gốc dự án. **Quay sẵn video từng bước vào 29/12**; bước nào chờ quá 30 giây thì chuyển sang video.

Đã thử lệnh ở bước 3 và 4. Bước 1, 2, 5 cần chạy thử trên máy demo sau khi ghép code cả nhóm.

## Chuẩn bị trước giờ trình bày

1. Kafka, MongoDB, HDFS, `processor`, `alerts`, backend và frontend đang chạy.
2. Đã chạy batch trên dữ liệu đầy đủ, để `batch_ranking` có sẵn kết quả.
3. Có file một tháng `exports\demo\openmeteo_2025_12.jsonl` (93.744 bản ghi, 55 MB). File nằm trong thư mục con nên lần chạy batch mặc định không đọc vào.
4. Mở sẵn hai tab: `http://localhost:5173` (web) và `http://localhost:9870/explorer.html#/climate` (HDFS).

## Bước 1. Thu dữ liệu một lần (45 giây)

```powershell
.\.venv\Scripts\python.exe Ingestion\collectors\weather_stream_collector.py --run-once --locations Hanoi
```

```powershell
docker compose -f processing\docker-compose.yaml logs --tail 5 processor
```

**Nói:** "Collector gọi API, kiểm tra dữ liệu rồi đẩy vào Kafka. Spark đọc từ Kafka và ghi vào MongoDB. Số mới đã lên web."

## Bước 2. Dữ liệu gốc trên HDFS (45 giây)

Mở tab HDFS, vào `raw` rồi `curated`.

**Nói:** "Thư mục raw giữ nguyên bản tin gốc, chỉ ghi thêm. Thư mục curated là Parquet đã khử trùng lặp, chia theo năm và tháng."

## Bước 3. Chạy batch trên một tháng (60 giây)

```powershell
$env:SPARK_MASTER = "local[4]"
```

```powershell
docker compose -f processing\docker-compose.yaml run --rm --no-deps --entrypoint python historical-batch -m processing.batch.views --dry-run --input /workspace/exports/demo/openmeteo_2025_12.jsonl
```

Mất khoảng 35 giây trên máy đã thử. Cuối màn hình có bảng top 10 tỉnh và quy luật theo giờ, gió, mưa.

**Nói trong lúc chờ:** "Spark đọc khoảng 94 nghìn bản ghi, bỏ bản trùng, ghép thời tiết với không khí cùng giờ rồi tổng hợp."

**Không bỏ `--dry-run`.** Thiếu nó, kết quả một tháng sẽ thay toàn bộ kết quả nhiều năm trong MongoDB.

## Bước 4. Kết quả trên toàn bộ lịch sử (45 giây)

```powershell
docker compose -f database\docker-compose.mongo.yml exec mongodb mongosh climate_db --quiet --eval "db.batch_ranking.find({period:'all'},{_id:0,rank:1,city:1,pm25_avg:1,days_over_who:1,days:1}).sort({rank:1,city:1}).limit(10).forEach(r=>print(r.rank,r.city,r.pm25_avg.toFixed(1),r.days_over_who+'/'+r.days))"
```

**Nói:** "Từ tháng 8/2022 đến hết 2025, Hà Nội có 1.218 trên 1.245 ngày vượt 15 µg/m³. Hà Nội, Bắc Ninh và Bắc Giang đồng hạng vì nằm chung một ô lưới của mô hình."

## Bước 5. Tắt Spark, gửi dữ liệu, bật lại (90 giây)

```powershell
docker compose -f processing\docker-compose.yaml kill processor
```

```powershell
.\.venv\Scripts\python.exe Ingestion\collectors\weather_stream_collector.py --run-once
```

```powershell
docker compose -f processing\docker-compose.yaml up -d processor
```

Mở web hoặc log `processor` để thấy dữ liệu gửi lúc Spark tắt vẫn được ghi.

**Nói:** "Khi Spark tắt, dữ liệu nằm chờ trong Kafka. Bật lại, Spark đọc tiếp từ checkpoint. Ghi đè theo `_id` nên không có bản trùng."

## Câu hỏi dễ gặp về phần batch

**Vì sao tính lại toàn bộ mà không cộng dồn?** Đây là tầng batch của Lambda. Tính lại từ dữ liệu gốc thì sửa quy tắc xong chỉ cần chạy lại, không phải vá số cũ.

**Vì sao ngưỡng 15 µg/m³?** Đó là khuyến nghị trung bình 24 giờ của WHO năm 2021.

**Các con số này có phải đo tại trạm không?** Không. Đây là kết quả mô hình lấy qua Open-Meteo.

**Không khí năm 2025 xấu hơn 2024 à?** Trung bình cả nước tăng từ 21,4 lên 28,3 µg/m³, nhưng nhóm không kết luận như vậy: chưa loại trừ được khả năng mô hình thay phiên bản giữa hai năm.
