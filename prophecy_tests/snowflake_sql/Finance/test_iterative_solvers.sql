-- Test: Finance macro - IRR, XIRR and Rate (Snowflake)
-- Validates the bisection solvers against Excel and against the exact values the
-- macro produces on DuckDB (the same constants as
-- prophecy_tests/python_gems/Finance/test_solvers_match_sql.py).
--
-- The solver is one fold expression, so 60, 120 or 1000 rounds compile to a query of
-- the same size. It also covers custom bounds, a NULL cash flow, and source columns
-- named like the fold's state (acc, i, lo, hi, flo).
-- Runs on Snowflake; the snowflake__ adapter folds the bisection with REDUCE.
--
-- The exact constants are the values the macro returns on DuckDB, and this
-- adapter must reproduce them to the last bit.

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE FINANCE_ITERATIVE_SOLVERS_SRC AS
SELECT CAST(-1000.0 AS DOUBLE) AS OUT_C, CAST(500.0 AS DOUBLE) AS F1, CAST(500.0 AS DOUBLE) AS F2, CAST(500.0 AS DOUBLE) AS F3, CAST(1100.0 AS DOUBLE) AS CASH_C, CAST(300.0 AS DOUBLE) AS C1, CAST(800.0 AS DOUBLE) AS C2, CAST(10.0 AS DOUBLE) AS NPER_C, CAST(-1295.05 AS DOUBLE) AS PMT_C, CAST(10000.0 AS DOUBLE) AS PV_C, CAST(0.0 AS DOUBLE) AS FV_C,
    CAST('2024-01-01' AS DATE) AS D0, CAST('2024-12-31' AS DATE) AS D1, CAST('2024-04-15' AS DATE) AS E1, CAST('2025-02-10' AS DATE) AS E2
{% endset %}
{% do run_query(create_src) %}
{% set create_names_src %}
CREATE OR REPLACE TEMPORARY TABLE FINANCE_ITERATIVE_SOLVERS_NAMES_SRC AS
SELECT 1 AS K, CAST(-1000.0 AS DOUBLE) AS ACC, CAST(500.0 AS DOUBLE) AS I, CAST(500.0 AS DOUBLE) AS LO, CAST(500.0 AS DOUBLE) AS HI, CAST(42.0 AS DOUBLE) AS FLO
UNION ALL
SELECT 2, CAST(-1000.0 AS DOUBLE), CAST(NULL AS DOUBLE), CAST(500.0 AS DOUBLE), CAST(500.0 AS DOUBLE), CAST(42.0 AS DOUBLE)
{% endset %}
{% do run_query(create_names_src) %}

-- IRR: -1000 followed by three inflows of 500 is 23.375%, default bracket and 60 rounds
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_ITERATIVE_SOLVERS_SRC'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='OUT_C,F1,F2,F3',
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
{% if actual != 0.23375192852825866 %}
    {{ exceptions.raise_compiler_error("Finance IRR test FAILED: expected exactly 0.23375192852825866, got " ~ actual) }}
{% endif %}

-- IRR with 120 rounds: the answer stops moving after about 60
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_ITERATIVE_SOLVERS_SRC'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='OUT_C,F1,F2,F3',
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
    relation_name=['FINANCE_ITERATIVE_SOLVERS_SRC'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='OUT_C,F1,F2,F3',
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
    relation_name=['FINANCE_ITERATIVE_SOLVERS_SRC'],
    function_type='XIRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='OUT_C,CASH_C',
    date_list='D0,D1',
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
{% if actual != 0.09999999999999998 %}
    {{ exceptions.raise_compiler_error("Finance XIRR test FAILED: expected exactly 0.09999999999999998, got " ~ actual) }}
{% endif %}

-- XIRR with gaps of 105 and 406 days, which 365 does not divide
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_ITERATIVE_SOLVERS_SRC'],
    function_type='XIRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='OUT_C,C1,C2',
    date_list='D0,E1,E2',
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
{% if actual != 0.11438711927555156 %}
    {{ exceptions.raise_compiler_error("Finance XIRR uneven gaps test FAILED: expected exactly 0.11438711927555156, got " ~ actual) }}
{% endif %}

-- Rate: a 10000 loan repaid at 1295.05 for 10 periods is about 5%
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_ITERATIVE_SOLVERS_SRC'],
    function_type='Rate',
    output_column='finance_result',
    rate='',
    nper='NPER_C',
    pmt='PMT_C',
    pv='PV_C',
    fv='FV_C',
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
{% if actual != 0.05000067582742894 %}
    {{ exceptions.raise_compiler_error("Finance Rate test FAILED: expected exactly 0.05000067582742894, got " ~ actual) }}
{% endif %}

-- IRR over columns named acc, i, lo, hi (and an extra flo): the fold's own names must
-- not shadow them. Row 2 has a NULL cash flow, which gives NULL rather than a bound.
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_ITERATIVE_SOLVERS_NAMES_SRC'],
    function_type='IRR',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='ACC,I,LO,HI',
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
ORDER BY K
{% endset %}
{% set results = run_query(macro_query) %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if actual != 0.23375192852825866 %}
    {{ exceptions.raise_compiler_error("Finance IRR column names test FAILED: expected exactly 0.23375192852825866, got " ~ actual) }}
{% endif %}
{% if results.columns[-1].values()[1] is not none %}
    {{ exceptions.raise_compiler_error("Finance IRR NULL test FAILED: expected NULL for a NULL cash flow, got " ~ results.columns[-1].values()[1]) }}
{% endif %}

{% endif %}

SELECT 1 WHERE 1=0
