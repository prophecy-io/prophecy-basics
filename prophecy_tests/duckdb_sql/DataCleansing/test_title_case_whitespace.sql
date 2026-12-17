-- Test: DataCleansing Title Case changes only letter case and keeps every whitespace character in place.
-- Runs of spaces, tabs and leading/trailing whitespace must survive; '' stays '' and NULL stays NULL.

WITH test_data AS (
    SELECT 1 AS id, 'a  b' || chr(9) || 'c' AS name
    UNION ALL
    SELECT 2 AS id, '  hello   wORLD ' AS name
    UNION ALL
    SELECT 3 AS id, '' AS name
    UNION ALL
    SELECT 4 AS id, NULL AS name
    UNION ALL
    SELECT 5 AS id, 'élan  ÉCOLE' AS name
),

expected_result AS (
    SELECT 1 AS id, 'A  B' || chr(9) || 'C' AS title_name
    UNION ALL
    SELECT 2 AS id, '  Hello   World ' AS title_name
    UNION ALL
    SELECT 3 AS id, '' AS title_name
    UNION ALL
    SELECT 4 AS id, NULL AS title_name
    UNION ALL
    SELECT 5 AS id, 'Élan  École' AS title_name
),

actual_title AS (
    {{ prophecy_basics.DataCleansing(
        relation_name=['test_data'],
        schema=[{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}],
        modifyCase='makeTitlecase',
        columnNames=['name']
    ) }}
)

-- Test passes if every row matches (returns 0 rows)
-- Test fails if any value differs or a row is missing (returns rows)
SELECT
    'DataCleansing Title Case whitespace test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id,
    expected.title_name AS expected_name,
    actual.name AS actual_name
FROM expected_result expected
FULL OUTER JOIN actual_title actual ON expected.id = actual.id
WHERE expected.title_name IS DISTINCT FROM actual.name
   OR expected.id IS NULL
   OR actual.id IS NULL
