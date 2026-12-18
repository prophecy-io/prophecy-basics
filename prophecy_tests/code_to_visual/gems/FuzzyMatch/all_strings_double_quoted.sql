{{
  config({
    "materialized": "ephemeral"
  })
}}

WITH src AS (

  SELECT 1 AS id, 1 AS source, 1 AS name

),

fuzzy AS (

  {{ prophecy_basics.FuzzyMatch(['src'], "MERGE", "source", "id", [{'columnName': 'name', 'matchFunction': 'name'}], 80, true) }}

)

SELECT *

FROM fuzzy
