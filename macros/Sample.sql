{#
  Sample Macro Gem
  ================

  Reduces a large table to a subset of rows: take the first or last N, skip N,
  systematic or random picks, or an exact percentage—with optional grouping so
  sampling happens independently within each group.

  Parameters:
    - relation_name (list): Source relation identifier(s) (e.g. `['src']`); joined in default__ inner SQL.
    - schema (string): JSON-serialized upstream schema as stored on the Python properties object.
    - sampleLevelSelection (string): 'sampleDataset' or 'sampleGroup'; carried for round-trip reconstruction.
    - dataColumns (list): Partition columns; [] samples whole table.
    - randomSeed: Seed for rand() / deterministic random modes (default 42).
    - currentModeSelection: 'firstN' | 'lastN' | 'skipN' | 'oneOfN' | 'oneInN' | 'randomN' | 'nPercent' | 'randomNPercent'.
    - numberN: Count N or percent depending on mode (defaults 100 or 10 for percent modes).

  Adapter Support:
    - default__ (Spark * except), bigquery__ (FARM_FINGERPRINT, MOD), snowflake__ (* exclude)

  Depends on schema parameter:
    Yes

  Macro Call Examples (default__):
    {{ prophecy_basics.Sample(['src'], '[{"name": "id"}]', 'sampleDataset', [], 42, 'firstN', 100) }}
    {{ prophecy_basics.Sample(['src'], '[{"name": "id"}, {"name": "g"}]', 'sampleGroup', ['g'], 42, 'randomN', 50) }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.Sample(['src'], '[{"name": "id"}]', 'sampleDataset', [], 42, 'firstN', 100) }}

    Resolved query (default__ — firstN, ungrouped):
      select * except (rn, random_rn, total_rows)
      from (
          select *,
              row_number() over (order by 1) as rn,
              row_number() over (order by rand(42)) as random_rn,
              count(*) over () as total_rows
          from src
      ) numbered_data
      where rn <= 100
#}
{% macro Sample(relation_name,
    schema,
    sampleLevelSelection,
    dataColumns,
    randomSeed,
    currentModeSelection,
    numberN,
    orderByColumns=[]) -%}
    {{ return(adapter.dispatch('Sample', 'prophecy_basics')(relation_name,
    schema,
    sampleLevelSelection,
    dataColumns,
    randomSeed,
    currentModeSelection,
    numberN,
    orderByColumns)) }}
{% endmacro %}

{%- macro default__Sample(relation_name, schema, sampleLevelSelection, dataColumns, randomSeed, currentModeSelection, numberN, orderByColumns=[]) -%}

{%- set seed_value = randomSeed | default(42) -%}
{%- set sample_size = numberN | default(100) -%}
{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{% set relation_sql = relation_list | join(', ') %}
{%- set quoted_data_cols = [] -%}
{%- for col in dataColumns -%}
    {%- do quoted_data_cols.append(prophecy_basics.quote_identifier(col)) -%}
{%- endfor -%}
{%- set quoted_data_cols_str = quoted_data_cols | join(', ') -%}
{%- set order_parts = [] -%}
{%- if currentModeSelection == 'firstN' or currentModeSelection == 'lastN' -%}
    {%- for r in orderByColumns -%}
        {%- if r.expression.expression | trim != '' -%}
            {%- set part = r.expression.expression | trim ~ " " -%}
            {%- if r.sortType == 'asc' -%}
                {%- set part = part ~ "asc" -%}
            {%- elif r.sortType == 'asc_nulls_last' -%}
                {%- set part = part ~ "asc nulls last" -%}
            {%- elif r.sortType == 'desc_nulls_first' -%}
                {%- set part = part ~ "desc nulls first" -%}
            {%- else -%}
                {%- set part = part ~ "desc" -%}
            {%- endif -%}
            {%- do order_parts.append(part) -%}
        {%- endif -%}
    {%- endfor -%}
{%- endif -%}
{%- set order_by_clause = order_parts | join(', ') -%}

{%- if dataColumns | length > 0 -%}
    {%- set rn_order_by = order_by_clause if order_by_clause | length > 0 else quoted_data_cols_str -%}
    {%- set innerQuery = "
        select *,
            row_number() over (partition by " ~ quoted_data_cols_str ~ " order by " ~ rn_order_by ~ ") as rn,
            row_number() over (partition by " ~ quoted_data_cols_str ~ " order by rand(" ~ seed_value ~ ")) as random_rn,
            count(*) over (partition by " ~ quoted_data_cols_str ~ ") as group_rows,
            count(*) over () as total_rows
        from " ~ relation_sql
        -%}
{%- else -%}
    {%- set rn_order_by = order_by_clause if order_by_clause | length > 0 else "1" -%}
    {%- set innerQuery = "
        select *,
            row_number() over (order by " ~ rn_order_by ~ ") as rn,
            row_number() over (order by rand(" ~ seed_value ~ ")) as random_rn,
            count(*) over () as total_rows
        from " ~ relation_sql
        -%}
{%- endif -%}

{%- if currentModeSelection == 'firstN' -%}
    -- Get first N rows
    select * except (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where rn <= {{ sample_size }}

{%- elif currentModeSelection == 'lastN' -%}
    -- Get last N rows
    select * except (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where {%- if dataColumns | length > 0 %} rn > greatest(0, group_rows - {{ sample_size }}) {%- else %} rn > greatest(0, total_rows - {{ sample_size }}) {%- endif %}
    order by rn

{%- elif currentModeSelection == 'skipN' -%}
    -- Skip first N rows, return the rest
    select * except (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where rn > {{ sample_size }}

{%- elif currentModeSelection == 'oneOfN' -%}
    -- Take the first row of every group of N rows (1 of every N rows)
    -- This returns rows 1, N+1, 2N+1, etc.
    select * except (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where (rn - 1) % greatest(1, {{ sample_size }}) = 0

{%- elif currentModeSelection == 'oneInN' -%}
    -- Take every Nth row (deterministic): rows N, 2N, 3N, etc.
    -- This replicates Alteryx behavior of systematic sampling
    select * except (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where rn % greatest(1, {{ sample_size }}) = 0

{%- elif currentModeSelection == 'randomN' -%}
    -- Get N random rows (seeded for reproducibility)
    {%- if dataColumns | length > 0 -%}
        -- For grouped data, take N random rows from each group
        select * except (rn, random_rn, total_rows, group_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= least({{ sample_size }}, group_rows)
    {%- else -%}
        -- For ungrouped data, take N random rows from entire dataset
        select * except (rn, random_rn, total_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= least({{ sample_size }}, total_rows)
    {%- endif -%}

{%- elif currentModeSelection == 'nPercent' -%}
    -- Return exactly N% of rows (deterministic, not probabilistic)
    -- This replicates Alteryx behavior of taking exact percentage
    {% set percent_val = sample_size | default(10) %}
    {% if percent_val > 100 %}
        {% set percent_val = 100 %}
    {% endif %}

    {%- if dataColumns | length > 0 -%}
        -- For grouped data, take N% from each group
        select * except (rn, random_rn, total_rows, group_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where rn <= ceiling(group_rows * {{ percent_val }} / 100.0)
    {%- else -%}
        -- For ungrouped data, take N% of total rows
        select * except (rn, random_rn, total_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where rn <= ceiling(total_rows * {{ percent_val }} / 100.0)
    {%- endif -%}

{%- elif currentModeSelection == 'randomNPercent' -%}
    -- Return exactly N% of rows randomly (seeded for reproducibility)
    {% set percent_val = sample_size | default(10) %}
    {% if percent_val > 100 %}
        {% set percent_val = 100 %}
    {% endif %}

    {%- if dataColumns | length > 0 -%}
        -- For grouped data, take N% random rows from each group
        select * except (rn, random_rn, total_rows, group_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= ceiling(group_rows * {{ percent_val }} / 100.0)
    {%- else -%}
        -- For ungrouped data, take N% random rows from entire dataset
        select * except (rn, random_rn, total_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= ceiling(total_rows * {{ percent_val }} / 100.0)
    {%- endif -%}

{%- else -%}
    {{ exceptions.raise_compiler_error("Sample: unknown sample type '" ~ currentModeSelection ~ "'. Expected one of: randomN, randomNPercent, firstN, lastN, oneOfN, skipN, oneInN, nPercent.") }}
{%- endif -%}

{%- endmacro -%}

{%- macro bigquery__Sample(relation_name, schema, sampleLevelSelection, dataColumns, randomSeed, currentModeSelection, numberN, orderByColumns=[]) -%}

{%- set seed_value = randomSeed | default(42) -%}
{%- set sample_size = numberN | default(100) -%}
{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{% set relation_sql = relation_list | join(', ') %}

{%- if dataColumns is string -%}
    {%- set dataColumns = fromjson(dataColumns) -%}
{%- endif -%}

{%- set bt = "`" -%}
{%- set ns = namespace(quoted_group_cols='') -%}
{%- if dataColumns and dataColumns | length > 0 -%}
    {%- for col in dataColumns -%}
        {%- if loop.first -%}
            {%- set ns.quoted_group_cols = bt ~ col ~ bt -%}
        {%- else -%}
            {%- set ns.quoted_group_cols = ns.quoted_group_cols ~ ', ' ~ bt ~ col ~ bt -%}
        {%- endif -%}
    {%- endfor -%}
{%- endif -%}
{%- set quoted_group_cols = ns.quoted_group_cols -%}
{%- set order_parts = [] -%}
{%- if currentModeSelection == 'firstN' or currentModeSelection == 'lastN' -%}
    {%- for r in orderByColumns -%}
        {%- if r.expression.expression | trim != '' -%}
            {%- set part = r.expression.expression | trim ~ " " -%}
            {%- if r.sortType == 'asc' -%}
                {%- set part = part ~ "ASC" -%}
            {%- elif r.sortType == 'asc_nulls_last' -%}
                {%- set part = part ~ "ASC NULLS LAST" -%}
            {%- elif r.sortType == 'desc_nulls_first' -%}
                {%- set part = part ~ "DESC NULLS FIRST" -%}
            {%- else -%}
                {%- set part = part ~ "DESC" -%}
            {%- endif -%}
            {%- do order_parts.append(part) -%}
        {%- endif -%}
    {%- endfor -%}
{%- endif -%}
{%- set order_by_clause = order_parts | join(', ') -%}
{%- set grouped_rn_order_by = order_by_clause if order_by_clause | length > 0 else quoted_group_cols -%}
{%- set dataset_rn_order_by = order_by_clause if order_by_clause | length > 0 else "1" -%}

{%- if currentModeSelection == 'firstN' -%}
    {%- if dataColumns | length > 0 -%}
        select * except (rn)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ grouped_rn_order_by }}) as rn
            from {{ relation_sql }}
        ) numbered_data
        where rn <= {{ sample_size }}
    {%- else -%}
        select * except (rn)
        from (
            select *,
                row_number() over (order by {{ dataset_rn_order_by }}) as rn
            from {{ relation_sql }}
        ) numbered_data
        where rn <= {{ sample_size }}
    {%- endif -%}

{%- elif currentModeSelection == 'lastN' -%}
    {%- if dataColumns | length > 0 -%}
        select * except (rn, group_rows, total_rows)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ grouped_rn_order_by }}) as rn,
                count(*) over (partition by {{ quoted_group_cols }}) as group_rows,
                count(*) over () as total_rows
            from {{ relation_sql }}
        ) numbered_data
        where rn > greatest(0, group_rows - {{ sample_size }})
        order by rn
    {%- else -%}
        select * except (rn, total_rows)
        from (
            select *,
                row_number() over (order by {{ dataset_rn_order_by }}) as rn,
                count(*) over () as total_rows
            from {{ relation_sql }}
        ) numbered_data
        where rn > greatest(0, total_rows - {{ sample_size }})
        order by rn
    {%- endif -%}

{%- elif currentModeSelection == 'skipN' -%}
    {%- if dataColumns | length > 0 -%}
        select * except (rn)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ quoted_group_cols }}) as rn
            from {{ relation_sql }}
        ) numbered_data
        where rn > {{ sample_size }}
    {%- else -%}
        select * except (rn)
        from (
            select *,
                row_number() over (order by 1) as rn
            from {{ relation_sql }}
        ) numbered_data
        where rn > {{ sample_size }}
    {%- endif -%}

{%- elif currentModeSelection == 'oneOfN' -%}
    {%- if dataColumns | length > 0 -%}
        select * except (rn)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ quoted_group_cols }}) as rn
            from {{ relation_sql }}
        ) numbered_data
        where MOD(rn - 1, greatest(1, {{ sample_size }})) = 0
    {%- else -%}
        select * except (rn)
        from (
            select *,
                row_number() over (order by 1) as rn
            from {{ relation_sql }}
        ) numbered_data
        where MOD(rn - 1, greatest(1, {{ sample_size }})) = 0
    {%- endif -%}

{%- elif currentModeSelection == 'oneInN' -%}
    {%- if dataColumns | length > 0 -%}
        select * except (rn)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ quoted_group_cols }}) as rn
            from {{ relation_sql }}
        ) numbered_data
        where MOD(rn, greatest(1, {{ sample_size }})) = 0
    {%- else -%}
        select * except (rn)
        from (
            select *,
                row_number() over (order by 1) as rn
            from {{ relation_sql }}
        ) numbered_data
        where MOD(rn, greatest(1, {{ sample_size }})) = 0
    {%- endif -%}

{%- elif currentModeSelection == 'randomN' -%}
    {%- if dataColumns | length > 0 -%}
        select * except (rn, random_rn, group_rows, total_rows)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ quoted_group_cols }}) as rn,
                row_number() over (partition by {{ quoted_group_cols }} order by FARM_FINGERPRINT(CONCAT(TO_JSON_STRING(STRUCT(t)), '-', CAST({{ seed_value }} AS STRING)))) as random_rn,
                count(*) over (partition by {{ quoted_group_cols }}) as group_rows,
                count(*) over () as total_rows
            from {{ relation_sql }} as t
        ) numbered_data
        where random_rn <= least({{ sample_size }}, group_rows)
    {%- else -%}
        select * except (rn, random_rn, total_rows)
        from (
            select *,
                row_number() over (order by 1) as rn,
                row_number() over (order by FARM_FINGERPRINT(CONCAT(TO_JSON_STRING(STRUCT(t)), '-', CAST({{ seed_value }} AS STRING)))) as random_rn,
                count(*) over () as total_rows
            from {{ relation_sql }} as t
        ) numbered_data
        where random_rn <= least({{ sample_size }}, total_rows)
    {%- endif -%}

{%- elif currentModeSelection == 'nPercent' -%}
    {% set percent_val = sample_size | default(10) %}
    {% if percent_val > 100 %}
        {% set percent_val = 100 %}
    {% endif %}

    {%- if dataColumns | length > 0 -%}
        select * except (rn, group_rows, total_rows)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ quoted_group_cols }}) as rn,
                count(*) over (partition by {{ quoted_group_cols }}) as group_rows,
                count(*) over () as total_rows
            from {{ relation_sql }}
        ) numbered_data
        where rn <= ceiling(group_rows * {{ percent_val }} / 100.0)
    {%- else -%}
        select * except (rn, total_rows)
        from (
            select *,
                row_number() over (order by 1) as rn,
                count(*) over () as total_rows
            from {{ relation_sql }}
        ) numbered_data
        where rn <= ceiling(total_rows * {{ percent_val }} / 100.0)
    {%- endif -%}

{%- elif currentModeSelection == 'randomNPercent' -%}
    {%- set percent_val = sample_size | default(10) -%}
    {%- if percent_val > 100 -%}
        {%- set percent_val = 100 -%}
    {%- endif -%}

    {%- if dataColumns | length > 0 -%}
        select * except (rn, random_rn, group_rows, total_rows)
        from (
            select *,
                row_number() over (partition by {{ quoted_group_cols }} order by {{ quoted_group_cols }}) as rn,
                row_number() over (partition by {{ quoted_group_cols }} order by FARM_FINGERPRINT(CONCAT(TO_JSON_STRING(STRUCT(t)), '-', CAST({{ seed_value }} AS STRING)))) as random_rn,
                count(*) over (partition by {{ quoted_group_cols }}) as group_rows,
                count(*) over () as total_rows
            from {{ relation_sql }} as t
        ) numbered_data
        where random_rn <= ceiling(group_rows * {{ percent_val }} / 100.0)
    {%- else -%}
        select * except (rn, random_rn, total_rows)
        from (
            select *,
                row_number() over (order by 1) as rn,
                row_number() over (order by FARM_FINGERPRINT(CONCAT(TO_JSON_STRING(STRUCT(t)), '-', CAST({{ seed_value }} AS STRING)))) as random_rn,
                count(*) over () as total_rows
            from {{ relation_sql }} as t
        ) numbered_data
        where random_rn <= ceiling(total_rows * {{ percent_val }} / 100.0)
    {%- endif -%}

{%- else -%}
    {{ exceptions.raise_compiler_error("Sample: unknown sample type '" ~ currentModeSelection ~ "'. Expected one of: randomN, randomNPercent, firstN, lastN, oneOfN, skipN, oneInN, nPercent.") }}
{%- endif -%}

{%- endmacro -%}

{%- macro snowflake__Sample(relation_name, schema, sampleLevelSelection, dataColumns, randomSeed, currentModeSelection, numberN, orderByColumns=[]) -%}

{%- set seed_value = randomSeed | default(42) -%}
{%- set sample_size = numberN | default(100) -%}

{# Parse dataColumns if string (e.g. from JSON) #}
{%- if dataColumns is string -%}
    {%- set dataColumns = fromjson(dataColumns) -%}
{%- endif -%}

{# Normalize relation name #}
{%- set relation_str = relation_name | join(', ') if (relation_name is iterable and relation_name is not string) else relation_name -%}

{# Build quoted group columns list - Following CountRecords pattern #}
{%- set quoted_cols = [] -%}
{%- if dataColumns and dataColumns | length > 0 -%}
    {% for col in dataColumns %}
        {%- set quoted_col = prophecy_basics.quote_identifier(col) -%}
        {%- do quoted_cols.append(quoted_col) -%}
    {% endfor %}
{%- endif -%}
{%- set quoted_group_cols = quoted_cols | join(', ') -%}
{%- set order_parts = [] -%}
{%- if currentModeSelection == 'firstN' or currentModeSelection == 'lastN' -%}
    {%- for r in orderByColumns -%}
        {%- if r.expression.expression | trim != '' -%}
            {%- set part = r.expression.expression | trim ~ " " -%}
            {%- if r.sortType == 'asc' -%}
                {%- set part = part ~ "asc nulls first" -%}
            {%- elif r.sortType == 'asc_nulls_last' -%}
                {%- set part = part ~ "asc nulls last" -%}
            {%- elif r.sortType == 'desc_nulls_first' -%}
                {%- set part = part ~ "desc nulls first" -%}
            {%- else -%}
                {%- set part = part ~ "desc nulls last" -%}
            {%- endif -%}
            {%- do order_parts.append(part) -%}
        {%- endif -%}
    {%- endfor -%}
{%- endif -%}
{%- set order_by_clause = order_parts | join(', ') -%}

{%- if dataColumns | length > 0 -%}
    {%- set rn_order_by = order_by_clause if order_by_clause | length > 0 else quoted_group_cols -%}
    {%- set innerQuery = "
        select *,
            row_number() over (partition by " ~ quoted_group_cols ~ " order by " ~ rn_order_by ~ ") as rn,
            row_number() over (partition by " ~ quoted_group_cols ~ " order by random(" ~ seed_value ~ ")) as random_rn,
            count(*) over (partition by " ~ quoted_group_cols ~ ") as group_rows,
            count(*) over () as total_rows
        from " ~ relation_str
        -%}
{%- else -%}
    {%- set rn_order_by = order_by_clause if order_by_clause | length > 0 else "1" -%}
    {%- set innerQuery = "
        select *,
            row_number() over (order by " ~ rn_order_by ~ ") as rn,
            row_number() over (order by random(" ~ seed_value ~ ")) as random_rn,
            count(*) over () as total_rows
        from " ~ relation_str
        -%}
{%- endif -%}

{%- if currentModeSelection == 'firstN' -%}
    select * exclude (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where rn <= {{ sample_size }}

{%- elif currentModeSelection == 'lastN' -%}
    select * exclude (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where {%- if dataColumns | length > 0 %} rn > greatest(0, group_rows - {{ sample_size }}) {%- else %} rn > greatest(0, total_rows - {{ sample_size }}) {%- endif %}
    order by rn

{%- elif currentModeSelection == 'skipN' -%}
    select * exclude (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where rn > {{ sample_size }}

{%- elif currentModeSelection == 'oneOfN' -%}
    select * exclude (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where mod(rn - 1, greatest(1, {{ sample_size }})) = 0

{%- elif currentModeSelection == 'oneInN' -%}
    select * exclude (rn, random_rn, total_rows{%- if dataColumns | length > 0 -%}, group_rows{%- endif -%})
    from (
        {{ innerQuery }}
    ) numbered_data
    where mod(rn, greatest(1, {{ sample_size }})) = 0

{%- elif currentModeSelection == 'randomN' -%}
    {%- if dataColumns | length > 0 -%}
        select * exclude (rn, random_rn, total_rows, group_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= least({{ sample_size }}, group_rows)
    {%- else -%}
        select * exclude (rn, random_rn, total_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= least({{ sample_size }}, total_rows)
    {%- endif -%}

{%- elif currentModeSelection == 'nPercent' -%}
    {% set percent_val = sample_size | default(10) %}
    {% if percent_val > 100 %}
        {% set percent_val = 100 %}
    {% endif %}

    {%- if dataColumns | length > 0 -%}
        select * exclude (rn, random_rn, total_rows, group_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where rn <= ceil(group_rows * {{ percent_val }} / 100.0)
    {%- else -%}
        select * exclude (rn, random_rn, total_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where rn <= ceil(total_rows * {{ percent_val }} / 100.0)
    {%- endif -%}

{%- elif currentModeSelection == 'randomNPercent' -%}
    {% set percent_val = sample_size | default(10) %}
    {% if percent_val > 100 %}
        {% set percent_val = 100 %}
    {% endif %}

    {%- if dataColumns | length > 0 -%}
        select * exclude (rn, random_rn, total_rows, group_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= ceil(group_rows * {{ percent_val }} / 100.0)
    {%- else -%}
        select * exclude (rn, random_rn, total_rows)
        from (
            {{ innerQuery }}
        ) numbered_data
        where random_rn <= ceil(total_rows * {{ percent_val }} / 100.0)
    {%- endif -%}

{%- else -%}
    {{ exceptions.raise_compiler_error("Sample: unknown sample type '" ~ currentModeSelection ~ "'. Expected one of: randomN, randomNPercent, firstN, lastN, oneOfN, skipN, oneInN, nPercent.") }}
{%- endif -%}

{%- endmacro -%}
