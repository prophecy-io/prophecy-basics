-- Test: FuzzyMatch scores two empty strings as identical (100) instead of dividing by zero
-- Rows 1 and 2 have an empty "middle" and the same city, row 3 has an empty "middle" and another city
--   1 vs 2: middle 100 (both empty), city 100 -> 100.0
--   1 vs 3: middle 100 (both empty), city PARIS vs TOKYO 0 -> 50.0
--   2 vs 3: same as 1 vs 3 -> 50.0
-- With a threshold of 60 only the 1 vs 2 pair is returned

WITH test_data AS (
    SELECT 1 AS id, '' AS middle, 'PARIS' AS city
    UNION ALL SELECT 2, '', 'PARIS'
    UNION ALL SELECT 3, '', 'TOKYO'
),

expected_all_pairs AS (
    SELECT '2' AS record_id1, '1' AS record_id2, 100.0 AS similarity_score
    UNION ALL SELECT '3', '1', 50.0
    UNION ALL SELECT '3', '2', 50.0
),

actual_all_pairs AS (
    {{ prophecy_basics.FuzzyMatch(
        'test_data',
        'PURGE',
        '',
        'id',
        [{'columnName': 'middle', 'matchFunction': 'custom'}, {'columnName': 'city', 'matchFunction': 'custom'}],
        0,
        true
    ) }}
),

expected_above_threshold AS (
    SELECT '2' AS record_id1, '1' AS record_id2, 100.0 AS similarity_score
),

actual_above_threshold AS (
    {{ prophecy_basics.FuzzyMatch(
        'test_data',
        'PURGE',
        '',
        'id',
        [{'columnName': 'middle', 'matchFunction': 'custom'}, {'columnName': 'city', 'matchFunction': 'custom'}],
        60,
        true
    ) }}
),

all_pairs_diff AS (
    SELECT 'all pairs: missing' AS problem, * FROM (SELECT * FROM expected_all_pairs EXCEPT SELECT * FROM actual_all_pairs)
    UNION ALL
    SELECT 'all pairs: unexpected', * FROM (SELECT * FROM actual_all_pairs EXCEPT SELECT * FROM expected_all_pairs)
),

threshold_diff AS (
    SELECT 'threshold 60: missing' AS problem, * FROM (SELECT * FROM expected_above_threshold EXCEPT SELECT * FROM actual_above_threshold)
    UNION ALL
    SELECT 'threshold 60: unexpected', * FROM (SELECT * FROM actual_above_threshold EXCEPT SELECT * FROM expected_above_threshold)
)

SELECT * FROM all_pairs_diff
UNION ALL
SELECT * FROM threshold_diff
