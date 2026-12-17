-- Test: Finance macro - IRR, XIRR and Rate (Databricks SQL)
-- Validates the three bisection solvers, which are the functions that used to hang
-- when the planner inlined one CTE per iteration.
-- Runs on a real Databricks cluster; the default__ adapter emits unix_date() arithmetic and one aggregate() per row.
--
-- Each case runs the macro with the default 60 rounds and compares the appended
-- result column against the value the bisection converges to.

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW finance_iterative_solvers_src AS
SELECT -1000.0 AS out_c, 500.0 AS f1, 500.0 AS f2, 500.0 AS f3, 1100.0 AS in_c, CAST('2024-01-01' AS DATE) AS d0, CAST('2024-12-31' AS DATE) AS d1, 10.0 AS nper_c, -1295.05 AS pmt_c, 10000.0 AS pv_c, 0.0 AS fv_c
{% endset %}
{% do run_query(create_src) %}

-- IRR: -1000, then 500 three times: 23.375% (bisection, 60 rounds)
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_iterative_solvers_src'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='out_c,f1,f2,f3',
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
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.23375192852825866) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: expected 0.23375192852825866 (+/- 0.000000001), got " ~ actual) }}
{% endif %}

-- XIRR: -1000 on 2024-01-01 against 1100 on 2024-12-31: 10%
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_iterative_solvers_src'],
    function_type='XIRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='out_c,in_c',
    date_list='d0,d1',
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
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.09999999999999998) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance XIRR test FAILED: expected 0.09999999999999998 (+/- 0.000000001), got " ~ actual) }}
{% endif %}

-- Rate: 10 payments of 1295.05 repay 10000: 5.0000676%
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_iterative_solvers_src'],
    function_type='Rate',
    output_column='finance_result',
    rate='',
    nper='nper_c',
    pmt='pmt_c',
    pv='pv_c',
    fv='fv_c',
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
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.05000067582742894) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance Rate test FAILED: expected 0.05000067582742894 (+/- 0.000000001), got " ~ actual) }}
{% endif %}

-- Rows with no answer return NULL instead of -0.99 or 10.
-- Row 1 has a root, row 2 has a NULL input, row 3 has no sign change.
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW finance_no_root_src AS
SELECT * FROM (VALUES
  (1, -1000.0, 500.0, 500.0, 500.0, -1000.0, 1100.0, CAST('2024-01-01' AS DATE), CAST('2024-12-31' AS DATE), 10.0, -1295.05, 10000.0, 0.0),
  (2, -1000.0, CAST(NULL AS DOUBLE), 500.0, 500.0, -1000.0, CAST(NULL AS DOUBLE), CAST('2024-01-01' AS DATE), CAST('2024-12-31' AS DATE), 10.0, CAST(NULL AS DOUBLE), 10000.0, 0.0),
  (3, 100.0, 200.0, 300.0, 400.0, 100.0, 200.0, CAST('2024-01-01' AS DATE), CAST('2024-12-31' AS DATE), 10.0, 100.0, 10000.0, 0.0)
) AS t(id, c0, c1, c2, c3, x0, x1, xd0, xd1, n, p, v, f)
{% endset %}
{% do run_query(create_src) %}

-- IRR: a NULL cash flow and flows with no sign change return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_no_root_src'],
    function_type='IRR',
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
    finance_rate='',
    reinvest_rate='',
    lo_bound='',
    hi_bound='',
    n_iter=''
) }}
{% endset %}
{% set results = run_query('select id, finance_result from (' ~ macro_query ~ ') order by id') %}
{% set actual = results.columns[1].values() %}
{% if actual[0] is none or (actual[0] | float - 0.23375192852825866) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: row 1 expected 0.23375192852825866 (+/- 0.000000001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: row 3 expected NULL, got " ~ actual[2]) }}
{% endif %}

-- IRR: a single cash flow returns NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_no_root_src'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='c0',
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
{% if actual[0] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: row 1 expected NULL, got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: row 3 expected NULL, got " ~ actual[2]) }}
{% endif %}

-- XIRR: a NULL cash flow and flows with no sign change return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_no_root_src'],
    function_type='XIRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='x0,x1',
    date_list='xd0,xd1',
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
{% if actual[0] is none or (actual[0] | float - 0.09999999999999998) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance XIRR test FAILED: row 1 expected 0.09999999999999998 (+/- 0.000000001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance XIRR test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is not none %}
    {{ exceptions.raise_compiler_error("Finance XIRR test FAILED: row 3 expected NULL, got " ~ actual[2]) }}
{% endif %}

-- Rate: a NULL input and payments that can never repay the loan return NULL
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_no_root_src'],
    function_type='Rate',
    output_column='finance_result',
    rate='',
    nper='n',
    pmt='p',
    pv='v',
    fv='f',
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
{% if actual[0] is none or (actual[0] | float - 0.05000067582742894) | abs > 0.000000001 %}
    {{ exceptions.raise_compiler_error("Finance Rate test FAILED: row 1 expected 0.05000067582742894 (+/- 0.000000001), got " ~ actual[0]) }}
{% endif %}
{% if actual[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance Rate test FAILED: row 2 expected NULL, got " ~ actual[1]) }}
{% endif %}
{% if actual[2] is not none %}
    {{ exceptions.raise_compiler_error("Finance Rate test FAILED: row 3 expected NULL, got " ~ actual[2]) }}
{% endif %}


{% endif %}

SELECT 1 WHERE 1=0
