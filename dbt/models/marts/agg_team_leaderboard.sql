SELECT
    team_id,
    sum(points) AS total_score,
    countDistinct(user_id) AS active_users,
    countIf(event_type = 'flag_submitted') AS flag_attempts,
    countIf(event_type = 'flag_submitted' AND is_correct = 1) AS correct_flags,
    countIf(event_type = 'flag_submitted' AND is_correct = 0) AS failed_flags,
    countIf(event_type = 'hint_used') AS hints_used,
    countIf(event_type = 'challenge_completed') AS completed_challenges,

    min(event_ts) AS first_seen_ts,
    max(event_ts) AS last_seen_ts

FROM {{ ref('stg_user_events') }}
GROUP BY team_id
