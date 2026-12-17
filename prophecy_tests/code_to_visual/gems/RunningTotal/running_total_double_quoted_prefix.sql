WITH source AS (

  SELECT 1 AS id, 'a' AS city, 1.5 AS amount, 1 AS qty, CURRENT_TIMESTAMP AS created_at

)

{{ prophecy_basics.RunningTotal(['source'], [], ['amount'], "rt_", []) }}
