-- Test: Regex Match on DuckDB treats \b as a word boundary
with src as (
    select 'in USA now' as text
    union all
    select 'USAB' as text
),

actual_result as (
    {{ prophecy_basics.Regex(['src'], [], '', 'text', '\\bUSA\\b', 'match', false, false, '', false, 'splitColumns', 1, 'dropExtraWithoutWarning', 'g', 'is_match', false, '_r') }}
)

select 'Regex \bUSA\b word boundary test failed' as test_name, text, is_match
from actual_result
where (text = 'in USA now' and cast(is_match as integer) != 1)
   or (text = 'USAB' and cast(is_match as integer) != 0)
