SELECT *
FROM {{ ref('stg_user_events') }}
WHERE points < 0
