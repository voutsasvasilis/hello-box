# Data Platform



The project generates product events, publishes them to **Apache Kafka**, processes them with a Python stream processor, stores validated events in **ClickHouse**, stores raw/rejected JSON files in **MinIO**, and builds curated analytics models with **dbt**.

## Architecture

```text
Event Generator
      ↓
Apache Kafka topic: cyber.user-events
      ↓
Stream Processor
      ├── valid rows → ClickHouse cyber_range.raw_user_events
      ├── raw JSON → MinIO raw-events bucket
      ├── invalid rows → ClickHouse cyber_range.dead_letter_events
      └── rejected JSON → MinIO rejected-events bucket
      ↓
dbt models and tests
      ├── stg_user_events
      ├── agg_daily_user_activity
      └── agg_team_leaderboard
```

## Requirements

- Docker Desktop
- PowerShell

## Quick start on Windows

From the project folder, run:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\run_demo.ps1
```


## Explore More

Generate more Kafka events:

```powershell
docker compose run --rm event-generator python main.py --events 100 --sleep 0 --bad-event-rate 0.5
````


Re-Run Dag:
cyber_range_analytics Dag for the checks


## URLs

| Tool | URL | Credentials |
|---|---|---|
| Kafka UI | http://localhost:8080 | none |
| AirFlow | http://localhost:8081 | admin / admin |
| ClickHouse | http://localhost:8123/play | default / clickhouse123 |
| MinIO | http://localhost:9001 | admin / admin123 |



## What this demonstrates

- Kafka event ingestion
- Stream processing and validation
- Dead-letter handling
- ClickHouse real-time analytics
- MinIO as a local object-storage/data-lake layer
- dbt modelling and data-quality gates



