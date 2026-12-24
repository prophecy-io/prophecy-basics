-- Test: JSONParse vertical flattening of a JSON array at the top level (Databricks SQL)
-- Array elements are named by their position ("0", "1"). With ANSI mode on (the Databricks SQL default),
-- mixing that position with text names used to fail with CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE.

WITH test_data AS (
    SELECT 1 AS id, '[5, 6]' AS j
    UNION ALL
    SELECT 2 AS id, '{"a": 1}' AS j
),

expected_result AS (
    SELECT 1 AS id, '0' AS JSON_Name, '5' AS JSON_ValueString
    UNION ALL
    SELECT 1 AS id, '1' AS JSON_Name, '6' AS JSON_ValueString
    UNION ALL
    SELECT 2 AS id, 'a' AS JSON_Name, '1' AS JSON_ValueString
),

actual_result AS (
    {{ prophecy_basics.JSONParse(['test_data'], 'j', 'output_single_string_field', '', '', max_recurse_limit='', remaining_cols='id') }}
)

-- Test passes if actual and expected match (returns 0 rows)
(SELECT id, JSON_Name, JSON_ValueString FROM actual_result
 EXCEPT
 SELECT id, JSON_Name, JSON_ValueString FROM expected_result)
UNION ALL
(SELECT id, JSON_Name, JSON_ValueString FROM expected_result
 EXCEPT
 SELECT id, JSON_Name, JSON_ValueString FROM actual_result)
