-- Given columns id, country, first_name, age, when prefix new_ is added to country and first_name, then the output is id, new_country, new_first_name, age with values kept

WITH test_data AS (
    SELECT 1 AS id, 'US' AS country, 'Alice' AS first_name, 30 AS age
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['country', 'first_name'], 'editPrefixSuffix', ['id', 'country', 'first_name', 'age'], 'Prefix', 'new_') }}
)

SELECT
    'MultiColumnRename prefix test failed' AS test_name,
    *
FROM actual_result
WHERE NOT (id = 1 AND new_country = 'US' AND new_first_name = 'Alice' AND age = 30)
