-- Test: RecordID output column name containing a space
-- The generated id column must be named exactly as requested ("Record ID") and hold the ids.

WITH test_data AS (
    SELECT 'a' AS name
    UNION ALL SELECT 'b'
    UNION ALL SELECT 'c'
),

actual AS (
    {{ prophecy_basics.RecordID(
        ['test_data'],
        'incremental',
        'Record ID',
        'string',
        3,
        1,
        'tableLevel',
        'last_column',
        [],
        []
    ) }}
),

expected AS (
    SELECT '001' AS record_id
    UNION ALL SELECT '002'
    UNION ALL SELECT '003'
)

SELECT
    'RecordID column name with space test failed' AS test_name,
    COALESCE(a."Record ID", 'missing') AS actual_id,
    e.record_id AS expected_id
FROM expected e
FULL OUTER JOIN actual a ON a."Record ID" = e.record_id
WHERE a."Record ID" IS NULL OR e.record_id IS NULL
