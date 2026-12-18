{{
  config({
    "materialized": "ephemeral"
  })
}}

WITH upstream_cte AS (

  SELECT 1 AS id, 1.0 AS q1

),

transposed AS (

  {{ prophecy_basics.Transpose(['upstream_cte'], ['id'], ['q1'], 'Name', 'Value', ['id', 'region', 'q1', 'q2', 'q3', "x', 'y", 'say "hi"', 'café']) }}

)

SELECT *

FROM transposed
