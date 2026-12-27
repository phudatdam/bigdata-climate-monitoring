# Bat ca he thong. Them -NoHdfs neu may thieu RAM.
param([switch]$NoHdfs)
Set-Location (Join-Path $PSScriptRoot "..")
function Run { docker compose @args; if ($LASTEXITCODE -ne 0) { Write-Host "Loi: docker compose $args" -ForegroundColor Red; exit 1 } }

if (!(Test-Path "Ingestion\config\.env")) { Write-Host "Thieu Ingestion\config\.env" -ForegroundColor Red; exit 1 }
Run -f Ingestion\docker-compose.yml up -d --wait kafka
Run -f database\docker-compose.mongo.yml up -d
# Sau khi Docker/WSL khoi dong lai, cong 27017 co the khong noi duoc tu Windows: restart de mo lai cong.
Run -f database\docker-compose.mongo.yml restart mongodb
& .\.venv\Scripts\python.exe Ingestion\scripts\create_kafka_topics.py
if (-not $NoHdfs) {
    Run -f hdfs\docker-compose.yml up -d
    Run -f hdfs\docker-compose.yml exec -T namenode hdfs dfsadmin -safemode wait
    Run -f processing\docker-compose.hdfs.yaml up -d --build raw-to-hdfs
}
Run -f processing\docker-compose.yaml up -d --build processor alerts
Write-Host "Doi Spark khoi dong (60 giay)..."
Start-Sleep -Seconds 60
Run -f Ingestion\docker-compose.scheduler.yml up -d --build
Start-Process powershell -ArgumentList "-NoExit", "-Command", "npm --prefix backend run dev"
Start-Process powershell -ArgumentList "-NoExit", "-Command", "npm --prefix frontend run dev"
Write-Host "Web: http://localhost:5173   HDFS: http://localhost:9870" -ForegroundColor Green
