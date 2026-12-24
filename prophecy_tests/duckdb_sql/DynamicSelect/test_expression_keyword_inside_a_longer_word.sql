WITH test_data AS (
    SELECT 1 AS id, 2 AS my_column_name, 3 AS amount
),

actual AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "id", "dataType": "Integer"}, {"name": "my_column_name", "dataType": "Integer"}, {"name": "amount", "dataType": "Integer"}], [], 'SELECT_EXPR', "column_name in ('id', 'my_column_name')") }}
),

expected AS (
    SELECT 1 AS id, 2 AS my_column_name
)

SELECT * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)
UNION ALL
SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
