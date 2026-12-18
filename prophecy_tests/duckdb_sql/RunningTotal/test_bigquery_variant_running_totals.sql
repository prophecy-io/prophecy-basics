-- Test: RunningTotal macro - bigquery__ variant (run on DuckDB)
-- There is no BigQuery engine in CI, but this variant builds standard SQL
-- (SUM OVER with ORDER BY and a ROWS frame), so DuckDB can run its output.
-- Guards the shared window code against regressions.
-- Returns rows where the running total differs from the expected 10, 30, 5.

WITH src AS (
    SELECT * FROM (VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)) AS t(id, g, amt)
),
result AS (
    {{ prophecy_basics.bigquery__RunningTotal(
        ['src'], ['g'], ['amt'], 'RunTot_',
        [{'expression': {'expression': 'id'}, 'sortType': 'asc'}]
    ) }}
)
SELECT id, "RunTot_amt"
FROM result
WHERE "RunTot_amt" != CASE id WHEN 1 THEN 10 WHEN 2 THEN 30 ELSE 5 END
