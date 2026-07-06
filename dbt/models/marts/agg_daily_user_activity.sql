SELECT
    event_date,
    user_id,
    team_id,
    count() AS total_events,
    sum(points) AS total_points,
    countIf(event_type = 'flag_submitted') AS flag_attempts,
    countIf(event_type = 'flag_submitted' AND is_correct = 1) AS correct_flags,
    countIf(event_type = 'flag_submitted' AND is_correct = 0) AS failed_flags,
    countIf(event_type = 'hint_used') AS hints_used,
    countIf(event_type = 'challenge_completed') AS completed_challenges,
    min(event_ts) AS first_event_ts,
    max(event_ts) AS last_event_ts
FROM {{ ref('stg_user_events') }}
GROUP BY
    event_date,
    user_id,
    team_id
