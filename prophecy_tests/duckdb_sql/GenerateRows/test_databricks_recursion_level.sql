-- Test: GenerateRows macro - recursion level clause of the Databricks variant (rendered on DuckDB)
-- Databricks stops a recursive CTE at 100 levels unless the CTE declares MAX RECURSION LEVEL, but
-- Databricks SQL cannot run here, so this test only renders the Databricks variant (default__GenerateRows)
-- and checks the CTE header in the SQL text, lower-cased with whitespace collapsed.
--
--   max_rows 1000, no source: the header declares max recursion level 1000
--   max_rows 1000, source:    the header declares max recursion level 1000
--   max_rows 100:             the header has no clause, the SQL Databricks already accepts

{% if execute %}
{% set cases = [
    {"name": "max_rows 1000 without a source relation", "relation": [], "max_rows": "1000", "expect": "with recursive gen max recursion level 1000 as ("},
    {"name": "max_rows 1000 with a source relation", "relation": "orders", "max_rows": "1000", "expect": "with recursive gen max recursion level 1000 as ("},
    {"name": "max_rows 100 keeps the default recursion limit", "relation": [], "max_rows": "100", "expect": "with recursive gen as ("}
] %}

{% for case in cases %}
    {% set rendered = prophecy_basics.default__GenerateRows(case.relation, '', '1', 'n <= 365', 'n + 1', 'n', case.max_rows, 'recursive') %}
    {% set normalized = modules.re.sub('\\s+', ' ', rendered | lower) %}
    {% if case.expect not in normalized %}
        {{ exceptions.raise_compiler_error("GenerateRows test '" ~ case.name ~ "' FAILED: expected the SQL to contain '" ~ case.expect ~ "', got " ~ normalized) }}
    {% endif %}
    {% if case.max_rows == '100' and 'max recursion level' in normalized %}
        {{ exceptions.raise_compiler_error("GenerateRows test '" ~ case.name ~ "' FAILED: expected no max recursion level clause, got " ~ normalized) }}
    {% endif %}
{% endfor %}

{% endif %}

SELECT 1 WHERE 1=0
