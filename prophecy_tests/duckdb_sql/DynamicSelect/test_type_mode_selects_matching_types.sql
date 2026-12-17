WITH test_data AS (
    SELECT 1 AS id, 'a' AS name, 3 AS amount
),

actual AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}], ['integer'], 'SELECT_TYPES', '') }}
),

expected AS (
    SELECT 1 AS id, 3 AS amount
)

SELECT * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)
UNION ALL
SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
