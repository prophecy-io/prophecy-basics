WITH test_data AS (
    SELECT 1 AS a, 2 AS b, 3 AS c
),

actual AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "a", "dataType": "Int64"}, {"name": "b", "dataType": "Int64"}, {"name": "c", "dataType": "Int64"}], [], 'SELECT_EXPR', "field_number < 2") }}
),

expected AS (
    SELECT 1 AS a, 2 AS b
)

SELECT * FROM (SELECT * FROM actual EXCEPT DISTINCT SELECT * FROM expected)
UNION ALL
SELECT * FROM (SELECT * FROM expected EXCEPT DISTINCT SELECT * FROM actual)
