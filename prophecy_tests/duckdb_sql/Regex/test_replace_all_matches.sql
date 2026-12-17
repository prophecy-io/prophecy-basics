-- Test: Regex macro replace mode replaces every match, not only the first
-- Given 'a1b2c3', replacing [0-9] with '#' must give 'a#b#c#'
-- Given 'aXbxc' and a case-insensitive pattern x, every x/X must be replaced

with src as (
    select 'a1b2c3' as text, 'case_sensitive' as scenario, 'a#b#c#' as expected
    union all
    select 'aXbxc' as text, 'case_insensitive' as scenario, 'a-b-c' as expected
),

case_sensitive_input as (
    select text, expected from src where scenario = 'case_sensitive'
),

case_insensitive_input as (
    select text, expected from src where scenario = 'case_insensitive'
),

case_sensitive_result as (
    {{ prophecy_basics.Regex(['case_sensitive_input'], [], '', 'text', '[0-9]', 'replace', false, false, '#', false, 'splitColumns', 1, 'dropExtraWithoutWarning', 'g', 'm', false, '_r') }}
),

case_insensitive_result as (
    {{ prophecy_basics.Regex(['case_insensitive_input'], [], '', 'text', 'x', 'replace', true, false, '-', false, 'splitColumns', 1, 'dropExtraWithoutWarning', 'g', 'm', false, '_r') }}
),

copy_unmatched_result as (
    {{ prophecy_basics.Regex(['case_sensitive_input'], [], '', 'text', '[0-9]', 'replace', false, false, '#', true, 'splitColumns', 1, 'dropExtraWithoutWarning', 'g', 'm', false, '_r') }}
)

select 'case_sensitive' as scenario, expected, text_r as actual from case_sensitive_result where text_r is distinct from expected
union all
select 'case_insensitive' as scenario, expected, text_r as actual from case_insensitive_result where text_r is distinct from expected
union all
select 'copy_unmatched_text' as scenario, expected, text_r as actual from copy_unmatched_result where text_r is distinct from expected
