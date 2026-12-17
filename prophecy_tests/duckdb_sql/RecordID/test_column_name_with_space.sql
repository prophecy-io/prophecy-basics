-- Test: RecordID output column name containing a space
-- The generated id column must be named exactly as requested ("Record ID") and hold the ids,
-- whether it is added as the first or the last column.

WITH test_data AS (
    SELECT 'a' AS name
    UNION ALL SELECT 'b'
    UNION ALL SELECT 'c'
),

id_first AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'Record ID', 'string', 3, 1, 'tableLevel', 'first_column', [], []) }}
),

id_last AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'Record ID', 'string', 3, 1, 'tableLevel', 'last_column', [], []) }}
),

actual AS (
    SELECT 'first_column' AS position, "Record ID" AS record_id FROM id_first
    UNION ALL
    SELECT 'last_column', "Record ID" FROM id_last
),

expected AS (
    SELECT p.position, e.record_id
    FROM (SELECT 'first_column' AS position UNION ALL SELECT 'last_column') p
    CROSS JOIN (SELECT '001' AS record_id UNION ALL SELECT '002' UNION ALL SELECT '003') e
)

SELECT
    'RecordID column name with space test failed' AS test_name,
    COALESCE(a.position, e.position) AS position,
    a.record_id AS actual_id,
    e.record_id AS expected_id
FROM expected e
FULL OUTER JOIN actual a ON a.position = e.position AND a.record_id = e.record_id
WHERE a.record_id IS NULL OR e.record_id IS NULL
