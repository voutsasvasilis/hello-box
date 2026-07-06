$ErrorActionPreference = "Stop"

Write-Host "Stopping and resetting local data..."
docker compose down -v --remove-orphans


Write-Host "Building local containers without cache..."
docker compose build --no-cache setup event-generator stream-processor dbt airflow

Write-Host "Starting Apache Kafka, Kafka UI, ClickHouse, and MinIO..."
docker compose up -d kafka kafka-ui clickhouse minio

Write-Host "Waiting for services to become ready..."
Start-Sleep -Seconds 45

Write-Host "Running setup..."
docker compose run --rm setup

Write-Host "Starting stream processor..."
docker compose up -d stream-processor

Write-Host "Waiting for stream processor..."
Start-Sleep -Seconds 10

Write-Host "Generating events..."
docker compose run --rm event-generator python main.py --events 200 --sleep 0 --bad-event-rate 0.2

Write-Host "Waiting for stream processor to consume messages..."
Start-Sleep -Seconds 25

Write-Host "Running dbt build..."
docker compose run --rm dbt dbt build --profiles-dir profiles

Write-Host "Starting Airflow..."
docker compose up -d airflow

Write-Host ""
Write-Host "Demo is ready."
Write-Host "Kafka UI:    http://localhost:8080"
Write-Host "ClickHouse:  http://localhost:8123/play"
Write-Host "MinIO:       http://localhost:9001"
Write-Host "Airflow:     http://localhost:8081"
Write-Host ""
Write-Host "ClickHouse login: default / clickhouse123"
Write-Host "MinIO login:      admin / admin123"
Write-Host "Airflow login:    admin / admin"
Write-Host ""
Write-Host "Useful ClickHouse queries:"
Write-Host "SELECT count() FROM cyber_range.raw_user_events;"
Write-Host "SELECT count() FROM cyber_range.dead_letter_events;"
Write-Host "SELECT * FROM cyber_range.agg_team_leaderboard ORDER BY total_score DESC LIMIT 10;"
