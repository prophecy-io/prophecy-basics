-- Test: Finance macro - DECIMAL inputs are computed and returned as DOUBLE (DuckDB)
-- Twelve monthly rates stored as DECIMAL(5,4) used to overflow DuckDB's decimal scale
-- limit (Out of Range Error: Needed scale 41 ... Max scale is 38) because the columns
-- were multiplied as decimals. Inputs are cast to double, so the result is a double.
--
-- Principal 1000.0 compounded over twelve periods of 5.25%: 1000 * 1.0525^12 = 1852.2...

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE finance_decimal_inputs_src AS
SELECT
    1000.0 AS principal_c,
    CAST(0.0525 AS DECIMAL(5,4)) AS r1, CAST(0.0525 AS DECIMAL(5,4)) AS r2,
    CAST(0.0525 AS DECIMAL(5,4)) AS r3, CAST(0.0525 AS DECIMAL(5,4)) AS r4,
    CAST(0.0525 AS DECIMAL(5,4)) AS r5, CAST(0.0525 AS DECIMAL(5,4)) AS r6,
    CAST(0.0525 AS DECIMAL(5,4)) AS r7, CAST(0.0525 AS DECIMAL(5,4)) AS r8,
    CAST(0.0525 AS DECIMAL(5,4)) AS r9, CAST(0.0525 AS DECIMAL(5,4)) AS r10,
    CAST(0.0525 AS DECIMAL(5,4)) AS r11, CAST(0.0525 AS DECIMAL(5,4)) AS r12
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
select finance_result, typeof(finance_result) as result_type from (
{{ prophecy_basics.Finance(
    relation_name=['finance_decimal_inputs_src'],
    function_type='FVSchedule',
    output_column='finance_result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='principal_c',
    value_list='r1,r2,r3,r4,r5,r6,r7,r8,r9,r10,r11,r12',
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
)
{% endset %}
{% set results = run_query(macro_query) %}
{% set actual = results.columns[0].values()[0] | float %}
{% set result_type = results.columns[1].values()[0] %}
{% set expected = 1000 * (1.0525 ** 12) %}
{% if (actual - expected) | abs > 0.001 %}
    {{ exceptions.raise_compiler_error("Finance FVSchedule decimal test FAILED: expected " ~ expected ~ " (+/- 0.001), got " ~ actual) }}
{% endif %}
{% if result_type != 'DOUBLE' %}
    {{ exceptions.raise_compiler_error("Finance FVSchedule decimal test FAILED: expected result type DOUBLE, got " ~ result_type) }}
{% endif %}

{% endif %}

SELECT 1 WHERE 1=0
