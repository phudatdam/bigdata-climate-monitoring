# Dung cac container, khong xoa du lieu. Dong rieng 2 cua so backend va frontend.
Set-Location (Join-Path $PSScriptRoot "..")
docker compose -f Ingestion\docker-compose.scheduler.yml stop
docker compose -f processing\docker-compose.yaml stop
docker compose -f processing\docker-compose.hdfs.yaml stop
docker compose -f hdfs\docker-compose.yml stop
docker compose -f database\docker-compose.mongo.yml stop
docker compose -f Ingestion\docker-compose.yml stop
