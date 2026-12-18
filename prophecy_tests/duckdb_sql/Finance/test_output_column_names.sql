-- Test: Finance macro - output column names (DuckDB)
-- An output name that is not a plain identifier must still produce a valid
-- query, and the result column must carry exactly the name the user typed.
-- Covers the closed-form select (FV) and the solver select (IRR).

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE finance_output_column_names_src AS
SELECT 0.05 AS rate_c, 10.0 AS nper_c, -100.0 AS pmt_c, -1000.0 AS pv_c, -1000.0 AS out_c, 1100.0 AS in_c
{% endset %}
{% do run_query(create_src) %}

-- FV with an output name containing a space
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_output_column_names_src'],
    function_type='FV',
    output_column='fv result',
    rate='rate_c',
    nper='nper_c',
    pmt='pmt_c',
    pv='pv_c',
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

-- IRR with an output name containing a space
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_output_column_names_src'],
    function_type='IRR',
    output_column='irr result',
    rate='',
    nper='',
    pmt='',
    pv='',
    fv='',
    pay_type='0',
    principal='',
    value_list='out_c,in_c',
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
{% if results.column_names[-1] != 'irr result' %}
    {{ exceptions.raise_compiler_error("Finance IRR output name test FAILED: expected column 'irr result', got " ~ results.column_names[-1]) }}
{% endif %}
{% set actual = results.columns[-1].values()[0] | float %}
{% if (actual - 0.1) | abs > 0.0001 %}
    {{ exceptions.raise_compiler_error("Finance IRR output name test FAILED: expected 0.1 (+/- 0.0001), got " ~ actual) }}
{% endif %}

-- FV with a plain output name keeps working
{% set macro_query %}
{{ prophecy_basics.Finance(
    relation_name=['finance_output_column_names_src'],
    function_type='FV',
    output_column='fv_plain',
    rate='rate_c',
    nper='nper_c',
    pmt='pmt_c',
    pv='pv_c',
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
{% if results.column_names[-1] != 'fv_plain' %}
    {{ exceptions.raise_compiler_error("Finance FV plain name test FAILED: expected column 'fv_plain', got " ~ results.column_names[-1]) }}
{% endif %}

{% endif %}

SELECT 1 WHERE 1=0
