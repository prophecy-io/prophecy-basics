-- Test: Imputation macro replacing a sentinel value (Databricks)
-- NULLs are never a candidate for the mode or the average, even when they outnumber every real value.
--
--   mode:    -1 is replaced by 5, the most frequent non-null value, although NULL occurs more often
--   average: -1 is replaced by the average of the non-null, non-sentinel values

WITH mode_input AS (
    SELECT 1 AS id, -1 AS qty
    UNION ALL SELECT 2, 5
    UNION ALL SELECT 3, 5
    UNION ALL SELECT 4, NULL
    UNION ALL SELECT 5, NULL
    UNION ALL SELECT 6, NULL
),

mode_actual AS (
    {{ prophecy_basics.Imputation(['mode_input'], [{"name": "id", "dataType": "Integer"}, {"name": "qty", "dataType": "Integer"}], ['qty'], 'user', '-1', 'mode', '', false, false) }}
),

mode_expected AS (
    SELECT 1 AS id, 5 AS qty
    UNION ALL SELECT 2, 5
    UNION ALL SELECT 3, 5
    UNION ALL SELECT 4, NULL
    UNION ALL SELECT 5, NULL
    UNION ALL SELECT 6, NULL
),

average_input AS (
    SELECT 1 AS id, -1 AS qty
    UNION ALL SELECT 2, 4
    UNION ALL SELECT 3, 6
    UNION ALL SELECT 4, NULL
    UNION ALL SELECT 5, NULL
),

average_actual AS (
    {{ prophecy_basics.Imputation(['average_input'], [{"name": "id", "dataType": "Integer"}, {"name": "qty", "dataType": "Integer"}], ['qty'], 'user', '-1', 'average', '', false, false) }}
),

average_expected AS (
    SELECT 1 AS id, 5 AS qty
    UNION ALL SELECT 2, 4
    UNION ALL SELECT 3, 6
    UNION ALL SELECT 4, NULL
    UNION ALL SELECT 5, NULL
)

-- Test passes if every case matches exactly (returns 0 rows)
SELECT 'mode: missing or unexpected row' AS test_name, id, qty FROM (
    (SELECT id, qty FROM mode_expected EXCEPT SELECT id, qty FROM mode_actual)
    UNION ALL
    (SELECT id, qty FROM mode_actual EXCEPT SELECT id, qty FROM mode_expected)
)
UNION ALL
SELECT 'mode: wrong row count', NULL, COUNT(*) FROM mode_actual HAVING COUNT(*) != 6
UNION ALL
SELECT 'average: missing or unexpected row', id, qty FROM (
    (SELECT id, qty FROM average_expected EXCEPT SELECT id, qty FROM average_actual)
    UNION ALL
    (SELECT id, qty FROM average_actual EXCEPT SELECT id, qty FROM average_expected)
)
UNION ALL
SELECT 'average: wrong row count', NULL, COUNT(*) FROM average_actual HAVING COUNT(*) != 5
