-- Test: UnionByName macro with column names that need quoting (DuckDB)
-- Names with a space ("first name") and a reserved word ("order") must be quoted,
-- including the null-filled column when one input lacks it.

WITH input_a AS (
    SELECT 1 AS "first name", 10 AS "order"
    UNION ALL
    SELECT 2 AS "first name", 20 AS "order"
),

input_b AS (
    SELECT 3 AS "first name"
),

actual_result AS (
    {{ prophecy_basics.UnionByName(
        ['input_a', 'input_b'],
        [
            [{"name": "first name", "dataType": "Integer"}, {"name": "order", "dataType": "Integer"}],
            [{"name": "first name", "dataType": "Integer"}]
        ],
        'allowMissingColumns'
    ) }}
),

summary AS (
    SELECT
        COUNT(*) AS row_count,
        SUM("first name") AS first_name_sum,
        SUM("order") AS order_sum,
        COUNT("order") AS order_non_null
    FROM actual_result
)

-- Test passes if the summary matches (returns 0 rows)
SELECT
    'UnionByName special column names test failed' AS test_name,
    row_count,
    first_name_sum,
    order_sum,
    order_non_null
FROM summary
WHERE row_count != 3
   OR first_name_sum != 6
   OR order_sum != 30
   OR order_non_null != 2
