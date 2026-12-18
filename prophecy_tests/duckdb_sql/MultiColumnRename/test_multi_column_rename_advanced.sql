-- Given columns id, country, first_name with country and first_name selected, when advanced rename uses concat(column_name,'_new'), then the output columns are id, country_new, first_name_new with the original values.

WITH test_data AS (
    SELECT 1 AS id, 'US' AS country, 'Ann' AS first_name UNION ALL SELECT 2, 'IN', 'Raj'
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['country', 'first_name'], 'advancedRename', ['id', 'country', 'first_name'], '', '', "concat(column_name,'_new')") }}
)

SELECT 'test_multi_column_rename_advanced failed' AS test_name, id, country_new, first_name_new
FROM actual_result
WHERE NOT ((id = 1 AND country_new = 'US' AND first_name_new = 'Ann') OR (id = 2 AND country_new = 'IN' AND first_name_new = 'Raj'))
   OR (SELECT count(*) FROM actual_result) != 2
