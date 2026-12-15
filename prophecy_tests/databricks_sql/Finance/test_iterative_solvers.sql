-- Test: Finance macro - IRR, XIRR and Rate (Databricks SQL)
-- Validates the bisection solvers against Excel and against the exact values the
-- macro produces on DuckDB (the same constants as
-- prophecy_tests/python_gems/Finance/test_solvers_match_sql.py).
--
-- The solver is one fold expression, so 60, 120 or 1000 rounds compile to a query of
-- the same size. It also covers custom bounds, a NULL cash flow, and source columns
-- named like the fold's state (acc, i, lo, hi, flo).
-- Runs on a real Databricks cluster; the default__ adapter folds the bisection with aggregate().
--
-- The constants are the values the macro returns on DuckDB. Spark's power() can
-- differ from DuckDB's by an ulp, so they are checked to 1e-12 here.

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW finance_iterative_solvers_src AS
SELECT CAST(-1000.0 AS DOUBLE) AS out_c, CAST(500.0 AS DOUBLE) AS f1, CAST(500.0 AS DOUBLE) AS f2, CAST(500.0 AS DOUBLE) AS f3, CAST(1100.0 AS DOUBLE) AS cash_c, CAST(300.0 AS DOUBLE) AS c1, CAST(800.0 AS DOUBLE) AS c2, CAST(10.0 AS DOUBLE) AS nper_c, CAST(-1295.05 AS DOUBLE) AS pmt_c, CAST(10000.0 AS DOUBLE) AS pv_c, CAST(0.0 AS DOUBLE) AS fv_c,
    CAST('2024-01-01' AS DATE) AS d0, CAST('2024-12-31' AS DATE) AS d1, CAST('2024-04-15' AS DATE) AS e1, CAST('2025-02-10' AS DATE) AS e2
{% endset %}
{% do run_query(create_src) %}
{% set create_names_src %}
CREATE OR REPLACE TEMPORARY VIEW finance_iterative_solvers_names_src AS
SELECT 1 AS k, CAST(-1000.0 AS DOUBLE) AS acc, CAST(500.0 AS DOUBLE) AS i, CAST(500.0 AS DOUBLE) AS lo, CAST(500.0 AS DOUBLE) AS hi, CAST(42.0 AS DOUBLE) AS flo
UNION ALL
SELECT 2, CAST(-1000.0 AS DOUBLE), CAST(NULL AS DOUBLE), CAST(500.0 AS DOUBLE), CAST(500.0 AS DOUBLE), CAST(42.0 AS DOUBLE)
{% endset %}
{% do run_query(create_names_src) %}

-- IRR: -1000 followed by three inflows of 500 is 23.375%, default bracket and 60 rounds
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
{% if (actual - 0.233752) | abs > 0.000001 %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: expected 0.233752 (+/- 0.000001), got " ~ actual) }}
{% endif %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.23375192852825866) | abs > 1e-12 %}
    {{ exceptions.raise_compiler_error("Finance IRR (macro constant) test FAILED: expected 0.23375192852825866 (+/- 1e-12), got " ~ actual) }}
{% endif %}

-- IRR with 120 rounds: the answer stops moving after about 60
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
    n_iter='120'
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.233752) | abs > 0.000001 %}
    {{ exceptions.raise_compiler_error("Finance IRR n_iter=120 test FAILED: expected 0.233752 (+/- 0.000001), got " ~ actual) }}
{% endif %}

-- IRR with a custom bracket [0, 1]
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
    lo_bound='0',
    hi_bound='1',
    n_iter=''
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.233752) | abs > 0.000001 %}
    {{ exceptions.raise_compiler_error("Finance IRR custom bounds test FAILED: expected 0.233752 (+/- 0.000001), got " ~ actual) }}
{% endif %}

-- XIRR: -1000 today against 1100 in 365 days is exactly 10% a year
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
    value_list='out_c,cash_c',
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
{% if (actual - 0.1) | abs > 0.000001 %}
    {{ exceptions.raise_compiler_error("Finance XIRR test FAILED: expected 0.1 (+/- 0.000001), got " ~ actual) }}
{% endif %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.09999999999999998) | abs > 1e-12 %}
    {{ exceptions.raise_compiler_error("Finance XIRR (macro constant) test FAILED: expected 0.09999999999999998 (+/- 1e-12), got " ~ actual) }}
{% endif %}

-- XIRR with gaps of 105 and 406 days, which 365 does not divide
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
    value_list='out_c,c1,c2',
    date_list='d0,e1,e2',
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
{% if (actual - 0.114387) | abs > 0.000001 %}
    {{ exceptions.raise_compiler_error("Finance XIRR uneven gaps test FAILED: expected 0.114387 (+/- 0.000001), got " ~ actual) }}
{% endif %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.11438711927555156) | abs > 1e-12 %}
    {{ exceptions.raise_compiler_error("Finance XIRR uneven gaps (macro constant) test FAILED: expected 0.11438711927555156 (+/- 1e-12), got " ~ actual) }}
{% endif %}

-- Rate: a 10000 loan repaid at 1295.05 for 10 periods is about 5%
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
{% if (actual - 0.0500007) | abs > 0.000001 %}
    {{ exceptions.raise_compiler_error("Finance Rate test FAILED: expected 0.0500007 (+/- 0.000001), got " ~ actual) }}
{% endif %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.05000067582742894) | abs > 1e-12 %}
    {{ exceptions.raise_compiler_error("Finance Rate (macro constant) test FAILED: expected 0.05000067582742894 (+/- 1e-12), got " ~ actual) }}
{% endif %}

-- IRR over columns named acc, i, lo, hi (and an extra flo): the fold's own names must
-- not shadow them. Row 2 has a NULL cash flow, which gives NULL rather than a bound.
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_iterative_solvers_names_src'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='acc,i,lo,hi',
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
ORDER BY k
{% endset %}
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.23375192852825866) | abs > 1e-12 %}
    {{ exceptions.raise_compiler_error("Finance IRR column names (macro constant) test FAILED: expected 0.23375192852825866 (+/- 1e-12), got " ~ actual) }}
{% endif %}
{% if results.columns[-1].values()[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR NULL test FAILED: expected NULL for a NULL cash flow, got " ~ results.columns[-1].values()[1]) }}
{% endif %}

{% endif %}

SELECT 1 WHERE 1=0
