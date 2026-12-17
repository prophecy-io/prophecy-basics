-- Test: Regex tokenize splitRows numbers token_position per source row (Databricks SQL)
-- Source data: ids 2 and 4 both hold 'x,y'
-- Expected: each id gets positions 1 and 2, so 4 rows and every id has positions 1 and 2

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_regex_split_rows_src AS
SELECT 2 AS id, 'x,y' AS text
UNION ALL SELECT 4 AS id, 'x,y' AS text
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.Regex(['test_regex_split_rows_src'], [], '', 'text', '([^,]+)', 'tokenize', false, false, '', false, 'splitRows', 3, 'dropExtraWithoutWarning', 'tok', 'm', false, '_r') }}
{% endset %}
{% set check_query %}
SELECT count(*) AS total, count_if(token_position = 1 AND tok = 'x') AS firsts, count_if(token_position = 2 AND tok = 'y') AS seconds
FROM ({{ macro_query }})
{% endset %}
{% set row = run_query(check_query).rows[0] %}
{% if row[0] != 4 or row[1] != 2 or row[2] != 2 %}
    {{ exceptions.raise_compiler_error("Regex splitRows test FAILED: expected 4 rows with 2 first and 2 second tokens, got " ~ row[0] ~ ", " ~ row[1] ~ ", " ~ row[2]) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0
