WITH test_data AS (
    SELECT 1 AS id, 2 AS name, 3 AS amount
),

like_rule AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}], [], 'SELECT_EXPR', "column_name like '%a%'") }}
),

field_number_rule AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}], [], 'SELECT_EXPR', "field_number < 2") }}
),

type_rule AS (
    {{ prophecy_basics.DynamicSelect(['test_data'], [{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}], [], 'SELECT_EXPR', "column_type = 'String'") }}
),

expected_like AS (
    SELECT 2 AS name, 3 AS amount
),

expected_field_number AS (
    SELECT 1 AS id, 2 AS name
),

expected_type AS (
    SELECT 2 AS name
)

SELECT 'like_rule' AS rule FROM (
    SELECT * FROM (SELECT * FROM like_rule EXCEPT SELECT * FROM expected_like)
    UNION ALL
    SELECT * FROM (SELECT * FROM expected_like EXCEPT SELECT * FROM like_rule)
)
UNION ALL
SELECT 'field_number_rule' AS rule FROM (
    SELECT * FROM (SELECT * FROM field_number_rule EXCEPT SELECT * FROM expected_field_number)
    UNION ALL
    SELECT * FROM (SELECT * FROM expected_field_number EXCEPT SELECT * FROM field_number_rule)
)
UNION ALL
SELECT 'type_rule' AS rule FROM (
    SELECT * FROM (SELECT * FROM type_rule EXCEPT SELECT * FROM expected_type)
    UNION ALL
    SELECT * FROM (SELECT * FROM expected_type EXCEPT SELECT * FROM type_rule)
)
