-- Test: RunningTotal sort options place NULLs where their labels say
-- Rows: (v, amt) = (3, 10), (NULL, 20), (1, 30). The running total on the NULL row shows where NULLs sort.
--   asc               ("ascending nulls first")  -> NULL first -> 20
--   asc_nulls_last    ("ascending nulls last")   -> NULL last  -> 60
--   desc_nulls_first  ("descending nulls first") -> NULL first -> 20
--   desc              ("descending nulls last")  -> NULL last  -> 60

WITH test_data AS (
    SELECT 1 AS id, 3 AS v, 10 AS amt
    UNION ALL
    SELECT 2 AS id, NULL AS v, 20 AS amt
    UNION ALL
    SELECT 3 AS id, 1 AS v, 30 AS amt
),

asc_totals AS (
    {{ prophecy_basics.RunningTotal(['test_data'], [], ['amt'], 'RunTot_', [{'expression': {'expression': 'v'}, 'sortType': 'asc'}]) }}
),

asc_nulls_last_totals AS (
    {{ prophecy_basics.RunningTotal(['test_data'], [], ['amt'], 'RunTot_', [{'expression': {'expression': 'v'}, 'sortType': 'asc_nulls_last'}]) }}
),

desc_nulls_first_totals AS (
    {{ prophecy_basics.RunningTotal(['test_data'], [], ['amt'], 'RunTot_', [{'expression': {'expression': 'v'}, 'sortType': 'desc_nulls_first'}]) }}
),

desc_totals AS (
    {{ prophecy_basics.RunningTotal(['test_data'], [], ['amt'], 'RunTot_', [{'expression': {'expression': 'v'}, 'sortType': 'desc'}]) }}
),

checks AS (
    SELECT 'asc (ascending nulls first): NULL row total should be 20' AS failed_check, 20 AS expected_total, "RunTot_amt" AS actual_total
    FROM asc_totals WHERE v IS NULL
    UNION ALL
    SELECT 'asc_nulls_last (ascending nulls last): NULL row total should be 60' AS failed_check, 60 AS expected_total, "RunTot_amt" AS actual_total
    FROM asc_nulls_last_totals WHERE v IS NULL
    UNION ALL
    SELECT 'desc_nulls_first (descending nulls first): NULL row total should be 20' AS failed_check, 20 AS expected_total, "RunTot_amt" AS actual_total
    FROM desc_nulls_first_totals WHERE v IS NULL
    UNION ALL
    SELECT 'desc (descending nulls last): NULL row total should be 60' AS failed_check, 60 AS expected_total, "RunTot_amt" AS actual_total
    FROM desc_totals WHERE v IS NULL
)

SELECT failed_check, expected_total, actual_total
FROM checks
WHERE actual_total != expected_total
