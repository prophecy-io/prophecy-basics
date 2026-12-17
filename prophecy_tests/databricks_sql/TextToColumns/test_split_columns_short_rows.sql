-- Test: TextToColumns macro - splitting into columns when a row has fewer tokens than requested (Databricks)
-- Under ANSI mode (the default on Databricks Runtime 17+ and serverless), reading a missing array
-- element raises INVALID_ARRAY_INDEX and fails the whole query. A short row must instead get NULL
-- in the columns it has no token for, and every source row must still be returned.
--
--   id 1: 'a,b,c'  fills all three columns
--   id 2: 'a'      fills the first column only
--   id 3: ''       the empty string is one empty token, so the first column is '' and the rest are NULL
--   id 4: NULL     every column is NULL

{% if execute %}

{% set macro_query %}
WITH source AS (
    SELECT 1 AS id, 'a,b,c' AS v
    UNION ALL SELECT 2, 'a'
    UNION ALL SELECT 3, ''
    UNION ALL SELECT 4, CAST(NULL AS STRING)
),
generated AS (
    {{ prophecy_basics.default__TextToColumns(['source'], 'v', ',', 'splitColumns', 3, False, 'part', 'out', 'token') }}
)
SELECT id, part_1_out, part_2_out, part_3_out FROM generated ORDER BY id
{% endset %}

{% set results = run_query(macro_query) %}
{% set expected = {
    "id": ["1", "2", "3", "4"],
    "part_1_out": ["a", "a", "", "None"],
    "part_2_out": ["b", "None", "None", "None"],
    "part_3_out": ["c", "None", "None", "None"]
} %}

{% if results.rows | length != 4 %}
    {{ exceptions.raise_compiler_error("TextToColumns short rows test FAILED: expected 4 rows, got " ~ (results.rows | length)) }}
{% endif %}
{% for col, values in expected.items() %}
    {% set actual = results.columns[col].values() | map('string') | list %}
    {% if actual != values %}
        {{ exceptions.raise_compiler_error("TextToColumns short rows test FAILED on column " ~ col ~ ": expected " ~ values ~ ", got " ~ actual) }}
    {% endif %}
{% endfor %}

{% endif %}

SELECT 1 WHERE 1=0
