-- Test: RecordID sort options place NULLs where their labels say, on every engine
-- Rows: v = 3, NULL, 1. The ID given to the NULL row shows where NULLs sort.
--   asc               ("ascending nulls first")  -> NULL sorts first -> ID 1
--   asc_nulls_last    ("ascending nulls last")   -> NULL sorts last  -> ID 3
--   desc_nulls_first  ("descending nulls first") -> NULL sorts first -> ID 1
--   desc              ("descending nulls last")  -> NULL sorts last  -> ID 3

WITH test_data AS (
    SELECT 1 AS id, 3 AS v
    UNION ALL
    SELECT 2 AS id, NULL AS v
    UNION ALL
    SELECT 3 AS id, 1 AS v
),

asc_ids AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'integer', 6, 1, 'groupLevel', 'last_column', [], [{'expression': {'expression': 'v'}, 'sortType': 'asc'}]) }}
),

asc_nulls_last_ids AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'integer', 6, 1, 'groupLevel', 'last_column', [], [{'expression': {'expression': 'v'}, 'sortType': 'asc_nulls_last'}]) }}
),

desc_nulls_first_ids AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'integer', 6, 1, 'groupLevel', 'last_column', [], [{'expression': {'expression': 'v'}, 'sortType': 'desc_nulls_first'}]) }}
),

desc_ids AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'integer', 6, 1, 'groupLevel', 'last_column', [], [{'expression': {'expression': 'v'}, 'sortType': 'desc'}]) }}
),

checks AS (
    SELECT 'asc (ascending nulls first): NULL row should get ID 1' AS failed_check, 1 AS expected_id, rid AS actual_id
    FROM asc_ids WHERE v IS NULL
    UNION ALL
    SELECT 'asc_nulls_last (ascending nulls last): NULL row should get ID 3', 3, rid
    FROM asc_nulls_last_ids WHERE v IS NULL
    UNION ALL
    SELECT 'desc_nulls_first (descending nulls first): NULL row should get ID 1', 1, rid
    FROM desc_nulls_first_ids WHERE v IS NULL
    UNION ALL
    SELECT 'desc (descending nulls last): NULL row should get ID 3', 3, rid
    FROM desc_ids WHERE v IS NULL
)

SELECT failed_check, expected_id, actual_id
FROM checks
WHERE actual_id != expected_id
