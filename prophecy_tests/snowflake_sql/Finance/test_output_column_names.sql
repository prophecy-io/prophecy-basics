-- Test: Finance macro - output column names (Snowflake)
-- An output name that is not a plain identifier must still produce a valid
-- query, and the result column must carry exactly the name the user typed.
-- Covers the closed-form select (FV).

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE FINANCE_OUTPUT_COLUMN_NAMES_SRC AS
SELECT 0.05 AS RATE_C, 10.0 AS NPER_C, -100.0 AS PMT_C, -1000.0 AS PV_C, -1000.0 AS OUT_C, 1100.0 AS IN_C
{% endset %}
{% do run_query(create_src) %}

-- FV with an output name containing a space
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_OUTPUT_COLUMN_NAMES_SRC'],
    function_type='FV',
    output_column='fv result',
    rate='RATE_C',
    nper='NPER_C',
    pmt='PMT_C',
    pv='PV_C',
    fv='',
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
{% if results.column_names[-1] != 'fv result' %}
    {{ exceptions.raise_compiler_error("Finance FV output name test FAILED: expected column 'fv result', got " ~ results.column_names[-1]) }}
{% endif %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 2886.6839) | abs > 0.001 %}
    {{ exceptions.raise_compiler_error("Finance FV output name test FAILED: expected 2886.6839 (+/- 0.001), got " ~ actual) }}
{% endif %}

-- FV with a plain output name keeps working
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['FINANCE_OUTPUT_COLUMN_NAMES_SRC'],
    function_type='FV',
    output_column='FV_PLAIN',
    rate='RATE_C',
    nper='NPER_C',
    pmt='PMT_C',
    pv='PV_C',
    fv='',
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
{% if results.column_names[-1] != 'FV_PLAIN' %}
    {{ exceptions.raise_compiler_error("Finance FV plain name test FAILED: expected column 'FV_PLAIN', got " ~ results.column_names[-1]) }}
{% endif %}

{% endif %}

SELECT 1 WHERE 1=0
