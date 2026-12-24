WITH test_data AS (
    SELECT 1 AS "O'Brien", 2 AS id, 3 AS amount
),

actual AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "O'Brien", "dataType": "Integer"}, {"name": "id", "dataType": "Integer"}, {"name": "amount", "dataType": "Integer"}], [], 'SELECT_EXPR', "column_name like '%i%'") }}
),

expected AS (
    SELECT 1 AS "O'Brien", 2 AS id
)

SELECT * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)
UNION ALL
SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
