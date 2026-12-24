-- Test: GenerateRows macro - how the bigquery__ adapter turns loop_expr into a value (DuckDB)
-- BigQuery SQL cannot run on DuckDB, so each case renders the adapter directly and checks that
-- the SQL contains the expected value expression (whitespace ignored). The adapter computes the
-- value at offset _gen_idx as init + _gen_idx * (0 <op> step), so the whole step is subtracted
-- or added every time.
--
--   n - (10) - (5):    each step subtracts 15 (not 5), because the step is (0 - (10) - (5))
--   n - 1:             plain subtraction
--   n + (1) + (2):     each step adds 3
--   n + payload.step:  the step comes from a column of the source relation

{% if execute %}
{% set cases = [] %}
{% do cases.append({"name": "subtracting two parenthesised amounts", "relation": [], "init": "100", "loop": "n - (10) - (5)", "expect": "(100) + _gen_idx * (0 - (10) - (5))"}) %}
{% do cases.append({"name": "subtracting a constant", "relation": [], "init": "100", "loop": "n - 1", "expect": "(100) + _gen_idx * (0 - 1)"}) %}
{% do cases.append({"name": "adding two parenthesised amounts", "relation": [], "init": "100", "loop": "n + (1) + (2)", "expect": "(100) + _gen_idx * (0 + (1) + (2))"}) %}
{% do cases.append({"name": "adding a source column", "relation": ["source_table"], "init": "1", "loop": "n + payload.step", "expect": "(1) + _gen_idx * (0 + payload.step)"}) %}

{% for case in cases %}
    {% set rendered = prophecy_basics.bigquery__GenerateRows(case.relation, '', case.init, 'n >= 0', case.loop, 'n', '4', 'recursive') %}
    {% set normalised = modules.re.sub('\\s+', ' ', rendered) %}
    {% if case.expect not in normalised %}
        {{ exceptions.raise_compiler_error("GenerateRows BigQuery test '" ~ case.name ~ "' FAILED: expected the SQL to contain " ~ case.expect ~ ", got " ~ normalised) }}
    {% endif %}
{% endfor %}

{% endif %}

SELECT 1 WHERE 1=0
