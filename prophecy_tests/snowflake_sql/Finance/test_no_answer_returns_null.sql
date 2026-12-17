-- Test: Finance macro - inputs with no answer return NULL (Snowflake)
-- CAGR with zero periods or a negative start value, NPER with a payment that cannot
-- reach the target, and MIRR / MXIRR with no inflow have no real answer. They return
-- NULL on every warehouse instead of inf, NaN, or an error.
-- Runs on Snowflake; the snowflake__ adapter emits datediff('day', ...) and SELECT * EXCLUDE.
--
-- Row 1 of the source table is valid for every function, and the other rows each break
-- one of them, so a guard that is too wide also fails here.
{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE FINANCE_NO_ANSWER_SRC AS
SELECT * FROM (VALUES
  (1, 10000.0, 19000.0, 5.0, 0.05, -100.0, 1000.0, -1000.0, 400.0, 500.0, 600.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE)),
  (2, 10000.0, 19000.0, 0.0, 0.05, -100.0, 1000.0, -1000.0, -500.0, -10.0, -10.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE)),
  (3, -100.0, 200.0, 5.0, 0.05, 100.0, -10000.0, -1000.0, 400.0, 500.0, 600.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE)),
  (4, 10000.0, 19000.0, 5.0, -1.5, -100.0, 1000.0, -1000.0, 400.0, 500.0, 600.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE))
) AS T(ID, B, E, PER, R, PMT, PV, C0, C1, C2, C3, D0, D1, D2, D3)
{% endset %}
{% do run_query(create_src) %}

-- CAGR: zero periods and a negative start value return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_NO_ANSWER_SRC'],
    function_type='CAGR',
    output_column='FINANCE_RESULT',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='',
    date_list='',
    begin_value='B',
    end_value='E',
    periods='PER',
    nominal_rate='',
    effect_rate='',
    npery='',
    finance_rate='',
    reinvest_rate='',
    lo_bound='',
    hi_bound='',
    n_iter=''
) }}
{% endset %}
{% set results = run_query('select ID, FINANCE_RESULT from (' ~ macro_query ~ ') order by ID') %}
{% set actual = results.columns[1].values() %}
{% if actual[0] is none or (actual[0] | float - 0.136974) | abs > 0.00001 %}
    {{ exceptions.raise_compiler_error("Finance CAGR test FAILED: row 1 expected 0.136974 (+/- 0.00001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance CAGR test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is not none %}
    {{ exceptions.raise_compiler_error("Finance CAGR test FAILED: row 3 expected NULL, got " ~ actual[2]) }}
{% endif %}
{% if actual[3] is none or (actual[3] | float - 0.136974) | abs > 0.00001 %}
    {{ exceptions.raise_compiler_error("Finance CAGR test FAILED: row 4 expected 0.136974 (+/- 0.00001), got " ~ actual[3]) }}
{% endif %}

-- NPER: a payment that cannot reach the target and a rate at or below -100% return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_NO_ANSWER_SRC'],
    function_type='NPER',
    output_column='FINANCE_RESULT',
    rate='R',
    nper='',
    pmt='PMT',
    pv='PV',
    fv='0',
    pay_type='0',
    principal='',
    value_list='',
    date_list='',
    begin_value='',
    end_value='',
    periods='',
    nominal_rate='',
    effect_rate='',
    npery='',
    finance_rate='',
    reinvest_rate='',
    lo_bound='',
    hi_bound='',
    n_iter=''
) }}
{% endset %}
{% set results = run_query('select ID, FINANCE_RESULT from (' ~ macro_query ~ ') order by ID') %}
{% set actual = results.columns[1].values() %}
{% if actual[0] is none or (actual[0] | float - 14.2067) | abs > 0.0001 %}
    {{ exceptions.raise_compiler_error("Finance NPER test FAILED: row 1 expected 14.2067 (+/- 0.0001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is none or (actual[1] | float - 14.2067) | abs > 0.0001 %}
    {{ exceptions.raise_compiler_error("Finance NPER test FAILED: row 2 expected 14.2067 (+/- 0.0001), got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is not none %}
    {{ exceptions.raise_compiler_error("Finance NPER test FAILED: row 3 expected NULL, got " ~ actual[2]) }}
{% endif %}
{% if actual[3] is not none %}
    {{ exceptions.raise_compiler_error("Finance NPER test FAILED: row 4 expected NULL, got " ~ actual[3]) }}
{% endif %}

-- MIRR: cash flows with no inflow return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_NO_ANSWER_SRC'],
    function_type='MIRR',
    output_column='FINANCE_RESULT',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='C0,C1,C2,C3',
    date_list='',
    begin_value='',
    end_value='',
    periods='',
    nominal_rate='',
    effect_rate='',
    npery='',
    finance_rate='0.10',
    reinvest_rate='0.12',
    lo_bound='',
    hi_bound='',
    n_iter=''
) }}
{% endset %}
{% set results = run_query('select ID, FINANCE_RESULT from (' ~ macro_query ~ ') order by ID') %}
{% set actual = results.columns[1].values() %}
{% if actual[0] is none or (actual[0] | float - 0.18446645852396637) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance MIRR test FAILED: row 1 expected 0.18446645852396637 (+/- 0.000000001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance MIRR test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is none or (actual[2] | float - 0.18446645852396637) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance MIRR test FAILED: row 3 expected 0.18446645852396637 (+/- 0.000000001), got " ~ actual[2]) }}
{% endif %}
{% if actual[3] is none or (actual[3] | float - 0.18446645852396637) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance MIRR test FAILED: row 4 expected 0.18446645852396637 (+/- 0.000000001), got " ~ actual[3]) }}
{% endif %}

-- MXIRR: cash flows with no inflow return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_NO_ANSWER_SRC'],
    function_type='MXIRR',
    output_column='FINANCE_RESULT',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='C0,C1,C2,C3',
    date_list='D0,D1,D2,D3',
    begin_value='',
    end_value='',
    periods='',
    nominal_rate='',
    effect_rate='',
    npery='',
    finance_rate='0.10',
    reinvest_rate='0.12',
    lo_bound='',
    hi_bound='',
    n_iter=''
) }}
{% endset %}
{% set results = run_query('select ID, FINANCE_RESULT from (' ~ macro_query ~ ') order by ID') %}
{% set actual = results.columns[1].values() %}
{% if actual[0] is none or (actual[0] | float - 0.3551603506923726) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance MXIRR test FAILED: row 1 expected 0.3551603506923726 (+/- 0.000000001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance MXIRR test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is none or (actual[2] | float - 0.3551603506923726) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance MXIRR test FAILED: row 3 expected 0.3551603506923726 (+/- 0.000000001), got " ~ actual[2]) }}
{% endif %}
{% if actual[3] is none or (actual[3] | float - 0.3551603506923726) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance MXIRR test FAILED: row 4 expected 0.3551603506923726 (+/- 0.000000001), got " ~ actual[3]) }}
{% endif %}

{% endif %}

SELECT 1 WHERE 1=0
