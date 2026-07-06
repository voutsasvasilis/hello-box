SELECT *
FROM {{ ref('stg_user_events') }}
WHERE event_ts > now() + INTERVAL 5 MINUTE
