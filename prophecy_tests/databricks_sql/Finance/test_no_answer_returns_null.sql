-- Test: Finance macro - inputs with no answer return NULL (Databricks SQL)
-- CAGR with zero periods or a negative start value, NPER with a payment that cannot
-- reach the target, and MIRR / MXIRR with no inflow have no real answer. They return
-- NULL on every warehouse instead of inf, NaN, or an error.
-- Runs on a real Databricks cluster; the default__ adapter emits unix_date() arithmetic and SELECT * EXCEPT.
--
-- Row 1 of the source table is valid for every function, and the other rows each break
-- one of them, so a guard that is too wide also fails here.
{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW finance_no_answer_src AS
SELECT * FROM (VALUES
  (1, 10000.0, 19000.0, 5.0, 0.05, -100.0, 1000.0, -1000.0, 400.0, 500.0, 600.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE)),
  (2, 10000.0, 19000.0, 0.0, 0.05, -100.0, 1000.0, -1000.0, -500.0, -10.0, -10.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE)),
  (3, -100.0, 200.0, 5.0, 0.05, 100.0, -10000.0, -1000.0, 400.0, 500.0, 600.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE)),
  (4, 10000.0, 19000.0, 5.0, -1.5, -100.0, 1000.0, -1000.0, 400.0, 500.0, 600.0, CAST('2024-01-01' AS DATE), CAST('2024-07-01' AS DATE), CAST('2025-01-01' AS DATE), CAST('2025-07-01' AS DATE))
) AS t(id, b, e, per, r, pmt, pv, c0, c1, c2, c3, d0, d1, d2, d3)
{% endset %}
{% do run_query(create_src) %}

-- CAGR: zero periods and a negative start value return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_no_answer_src'],
    function_type='CAGR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='',
    date_list='',
    begin_value='b',
    end_value='e',
    periods='per',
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
{% set results = run_query('select id, finance_result from (' ~ macro_query ~ ') order by id') %}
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
    relation_name=['finance_no_answer_src'],
    function_type='NPER',
    output_column='finance_result',
    rate='r',
    nper='',
    pmt='pmt',
    pv='pv',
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
{% set results = run_query('select id, finance_result from (' ~ macro_query ~ ') order by id') %}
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
    relation_name=['finance_no_answer_src'],
    function_type='MIRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='c0,c1,c2,c3',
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
{% set results = run_query('select id, finance_result from (' ~ macro_query ~ ') order by id') %}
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
    relation_name=['finance_no_answer_src'],
    function_type='MXIRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='c0,c1,c2,c3',
    date_list='d0,d1,d2,d3',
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
{% set results = run_query('select id, finance_result from (' ~ macro_query ~ ') order by id') %}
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
