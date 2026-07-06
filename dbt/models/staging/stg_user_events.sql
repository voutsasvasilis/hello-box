SELECT
    event_id,
    event_type,
    user_id,
    team_id,
    machine_id,
    difficulty,
    is_correct,
    points,
    event_ts,
    toDate(event_ts) AS event_date,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    ingested_at
FROM {{ source('cyber_range', 'raw_user_events') }}
