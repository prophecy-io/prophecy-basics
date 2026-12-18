WITH test_data AS (
    SELECT 1 AS column_type, 2 AS id
),

actual AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "column_type", "dataType": "String"}, {"name": "id", "dataType": "String"}], [], 'SELECT_EXPR', "column_name = 'id'") }}
),

expected AS (
    SELECT 2 AS id
)

SELECT * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)
UNION ALL
SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
