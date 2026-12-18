-- Test: Regex tokenize splitColumns with saveAllRemainingText (Databricks SQL)
-- Source data: 'a,b,c,d' and 'x,y' with 3 output columns
-- Expected: a, b, 'cd' and x, y, NULL (must not raise INVALID_ARRAY_INDEX under ANSI mode)

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_regex_save_all_src AS
SELECT 1 AS id, 'a,b,c,d' AS text
UNION ALL SELECT 2 AS id, 'x,y' AS text
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.Regex(['test_regex_save_all_src'], [], '', 'text', '([^,]+)', 'tokenize', false, false, '', false, 'splitColumns', 3, 'saveAllRemainingText', 'tok', 'm', false, '_r') }}
{% endset %}
{% set check_query %}
SELECT
    count_if(id = 1 AND tok1 = 'a' AND tok2 = 'b' AND tok3 = 'cd') AS long_row_ok,
    count_if(id = 2 AND tok1 = 'x' AND tok2 = 'y' AND tok3 IS NULL) AS short_row_ok
FROM ({{ macro_query }})
{% endset %}
{% set row = run_query(check_query).rows[0] %}
{% if row[0] != 1 or row[1] != 1 %}
    {{ exceptions.raise_compiler_error("Regex saveAllRemainingText test FAILED: expected both rows to match, got " ~ row[0] ~ ", " ~ row[1]) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0
