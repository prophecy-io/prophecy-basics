-- Test: RecordID macro - output column name containing a space (Databricks)
-- The generated id column must be named exactly as requested, in both positions, and be selectable by that name.

{% if execute %}
{% set cases = [] %}

{% for position in ['first_column', 'last_column'] %}
{% set macro_query %}
WITH test_data AS (
    SELECT 'a' AS name
    UNION ALL SELECT 'b'
    UNION ALL SELECT 'c'
),
generated AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental', 'Record ID', 'string', 3, 1, 'tableLevel', position, [], []) }}
)
SELECT `Record ID` AS id_value FROM generated ORDER BY id_value
{% endset %}
{% do cases.append({"name": "Record ID in " ~ position, "sql": macro_query}) %}
{% endfor %}

{% for case in cases %}
    {% set results = run_query(case.sql) %}
    {% set actual = results.columns['id_value'].values() | map('string') | list %}
    {% if actual != ['001', '002', '003'] %}
        {{ exceptions.raise_compiler_error("RecordID test '" ~ case.name ~ "' FAILED: expected ['001', '002', '003'], got " ~ actual) }}
    {% endif %}
{% endfor %}

{% endif %}

SELECT 1 WHERE 1=0
