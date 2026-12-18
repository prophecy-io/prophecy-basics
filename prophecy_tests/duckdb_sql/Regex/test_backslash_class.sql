-- Test: Regex Match on DuckDB keeps backslashes in the pattern (\d is a digit class)
with src as (
    select 'abc123' as text
),

actual_result as (
    {{ prophecy_basics.Regex(['src'], [], '', 'text', '\\d+', 'match', false, false, '', false, 'splitColumns', 1, 'dropExtraWithoutWarning', 'g', 'is_match', false, '_r') }}
)

select 'Regex \d+ should match abc123' as test_name, is_match
from actual_result
where cast(is_match as integer) != 1
