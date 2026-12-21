-- Test: MultiColumnRename macro with a suffix
-- The columns named in columnNames get the suffix, matched to the schema without regard
-- to case ('AMOUNT' renames amount), and a column that is not named keeps its name.
-- Reading the renamed columns by name fails the test if a rename is missing.

WITH test_data AS (
    SELECT 1 AS id, 'Ann' AS first_name, 10 AS amount
    UNION ALL
    SELECT 2 AS id, 'Bob' AS first_name, 20 AS amount
    UNION ALL
    SELECT 3 AS id, NULL AS first_name, NULL AS amount  -- NULL values
),

expected_result AS (
    SELECT 1 AS id, 'Ann' AS first_name_new, 10 AS amount_new
    UNION ALL
    SELECT 2 AS id, 'Bob' AS first_name_new, 20 AS amount_new
    UNION ALL
    SELECT 3 AS id, NULL AS first_name_new, NULL AS amount_new
),

renamed AS (
    {{ prophecy_basics.MultiColumnRename(
        ['test_data'],
        ['first_name', 'AMOUNT'],
        'editPrefixSuffix',
        ['id', 'first_name', 'amount'],
        'Suffix',
        '_new'
    ) }}
),

actual_result AS (
    SELECT id, first_name_new, amount_new FROM renamed
)

-- Test passes if every row matches (returns 0 rows)
-- Test fails if any value differs or a row is missing (returns rows)
SELECT
    'MultiColumnRename suffix test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id,
    expected.first_name_new AS expected_first_name,
    actual.first_name_new AS actual_first_name,
    expected.amount_new AS expected_amount,
    actual.amount_new AS actual_amount
FROM expected_result expected
FULL OUTER JOIN actual_result actual ON expected.id = actual.id
WHERE expected.first_name_new IS DISTINCT FROM actual.first_name_new
   OR expected.amount_new IS DISTINCT FROM actual.amount_new
   OR expected.id IS NULL
   OR actual.id IS NULL
