{#
  UnionByName Macro Gem
  =====================

  Stacks several tables on top of each other even when column names differ only
  by case or when some tables are missing columns: matching fields line up and gaps
  are filled with nulls, or you can require every table to match the first exactly.

  Parameters:
    - relation_name (list): Relation identifiers to union (e.g. `['a', 'b']`).
    - schemas (list): Parallel list of schemas (JSON string or list of {name, ...} fields).
    - missingColumnOps: 'allowMissingColumns' (union of all columns, NULL where absent) or
        'nameBasedUnionOperation' (strict: compiler error on extra/missing vs first relation).

  Adapter Support:
    - default__ (backtick quoting), snowflake__ (double-quote), duckdb__ (unquoted identifiers in select list)

  Depends on schema parameter:
    Yes

  Macro Call Examples (default__):
    {{ prophecy_basics.UnionByName(['a', 'b'], [schema_a, schema_b], 'allowMissingColumns') }}
    {{ prophecy_basics.UnionByName(['a', 'b'], [schema_a_json, schema_b_json], 'nameBasedUnionOperation') }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.UnionByName(['a', 'b'], [schema_a, schema_b], 'allowMissingColumns') }}

    Resolved query (default__ — illustrative; column lists come from merged schemas):
      with union_query as (
          select `id` as `id`, `name` as `name`, null as `region` from a
          union all
          select `id` as `id`, `name` as `name`, `region` as `region` from b
      )
      select * from union_query
#}
{% macro UnionByName(relation_name,
                     schemas,
                     missingColumnOps='allowMissingColumns') -%}
    {{ return(adapter.dispatch('UnionByName', 'prophecy_basics')(relation_name, schemas, missingColumnOps)) }}
{% endmacro %}

{% macro default__UnionByName(relation_name,
                     schemas,
                     missingColumnOps='allowMissingColumns') -%}

    {# Step 1: Normalize relation list #}
    {%- if relation_name is string -%}
        {%- set relations = relation_name.split(',') | map('trim') | list -%}
    {%- else -%}
        {%- set relations = relation_name | list -%}
    {%- endif -%}

    {%- if relations | length != schemas | length -%}
        {%- do exceptions.raise_compiler_error("UnionByName: got " ~ (relations | length) ~ " input tables but " ~ (schemas | length) ~ " column lists. Each input table needs exactly one column list, in the same order.") -%}
    {%- endif -%}

    {# Step 2: Capture column names AND build norm→actual dict per relation #}
    {%- set columns_per_relation = [] -%}
    {%- set norm_lookup_per_relation = [] -%}
    {%- for schema_blob in schemas -%}
        {%- if schema_blob is string -%}
            {%- set parsed = fromjson(schema_blob) -%}
        {%- else -%}
            {%- set parsed = schema_blob -%}
        {%- endif -%}

        {%- set input_name = relations[loop.index0] -%}
        {%- set col_list = [] -%}
        {%- set norm_dict = {} -%}
        {%- for f in parsed -%}
            {%- if (f.name | lower) in norm_dict -%}
                {%- do exceptions.raise_compiler_error("UnionByName: input '" ~ input_name ~ "' has columns '" ~ norm_dict[f.name | lower] ~ "' and '" ~ f.name ~ "' whose names differ only by letter case. Union By Name matches column names ignoring case, so rename one of them before this step.") -%}
            {%- endif -%}
            {%- do col_list.append(f.name) -%}
            {%- do norm_dict.update({f.name | lower: f.name}) -%}
        {%- endfor -%}
        {%- do columns_per_relation.append(col_list) -%}
        {%- do norm_lookup_per_relation.append(norm_dict) -%}
    {%- endfor -%}

    {# Step 3: Normalize column names and preserve original for final SELECT #}
    {%- set norm_to_original = {} -%}
    {%- set final_columns = [] -%}
    {%- for col in columns_per_relation[0] -%}
        {%- set norm = col | lower -%}
        {%- if norm not in norm_to_original -%}
            {%- do norm_to_original.update({norm: col}) -%}
            {%- do final_columns.append(norm) -%}
        {%- endif -%}
    {%- endfor -%}

    {# Step 4: Merge schema column names #}
    {%- if missingColumnOps == 'allowMissingColumns' -%}
        {%- for other_cols in columns_per_relation[1:] -%}
            {%- for c in other_cols -%}
                {%- set norm = c | lower -%}
                {%- if norm not in norm_to_original -%}
                    {%- do norm_to_original.update({norm: c}) -%}
                    {%- do final_columns.append(norm) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endfor -%}

    {%- elif missingColumnOps == 'nameBasedUnionOperation' -%}
        {%- for idx in range(1, columns_per_relation | length) -%}
            {%- set cur_lookup = norm_lookup_per_relation[idx] -%}
            {%- set extra = [] -%}
            {%- set missing = [] -%}
            {%- for c in columns_per_relation[idx] -%}
                {%- if c | lower not in norm_to_original -%}
                    {%- do extra.append(c | lower) -%}
                {%- endif -%}
            {%- endfor -%}
            {%- for c in final_columns if c not in cur_lookup -%}
                {%- do missing.append(c) -%}
            {%- endfor -%}
            {%- if extra or missing -%}
                {{ exceptions.raise_compiler_error(
                    "Column mismatch between first relation and relation "
                    ~ (idx + 1) ~ ". Extra: " ~ extra | join(', ')
                    ~ " | Missing: " ~ missing | join(', ')
                ) }}
            {%- endif -%}
        {%- endfor -%}

    {%- else -%}
        {{ exceptions.raise_compiler_error("Unsupported missingColumnOps value: " ~ missingColumnOps) }}
    {%- endif -%}

    {# Step 5: Pre-build ALL string fragments — zero concat in the hot loop #}
    {%- set bt = "`" -%}

    {%- set null_expr = {} -%}
    {%- for norm in final_columns -%}
        {%- do null_expr.update({norm: "null as " ~ bt ~ norm_to_original[norm] ~ bt}) -%}
    {%- endfor -%}

    {%- set actual_expr_per_rel = [] -%}
    {%- for idx in range(relations | length) -%}
        {%- set cur_lookup = norm_lookup_per_relation[idx] -%}
        {%- set expr = {} -%}
        {%- for norm in cur_lookup -%}
            {%- if norm in norm_to_original -%}
                {%- do expr.update({norm: bt ~ cur_lookup[norm] ~ bt ~ " as " ~ bt ~ norm_to_original[norm] ~ bt}) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do actual_expr_per_rel.append(expr) -%}
    {%- endfor -%}

    {# Step 6: Assemble SELECTs — inner loop is pure lookups, zero ~ concat #}
    {%- set selects = [] -%}
    {%- for idx in range(relations | length) -%}
        {%- set rel_expr = actual_expr_per_rel[idx] -%}
        {%- set parts = [] -%}
        {%- for norm in final_columns -%}
            {%- if norm in rel_expr -%}
                {%- do parts.append(rel_expr[norm]) -%}
            {%- else -%}
                {%- do parts.append(null_expr[norm]) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do selects.append("select " ~ parts | join(', ') ~ " from " ~ relations[idx]) -%}
    {%- endfor -%}

    with union_query as (
        {{ selects | join('\nunion all\n') }}
    )
    select * from union_query

{%- endmacro %}

{% macro snowflake__UnionByName(relation_name,
                     schemas,
                     missingColumnOps='allowMissingColumns') -%}

    {# Step 1: Normalize relation list #}
    {%- if relation_name is string -%}
        {%- set relations = relation_name.split(',') | map('trim') | list -%}
    {%- else -%}
        {%- set relations = relation_name | list -%}
    {%- endif -%}

    {%- if relations | length != schemas | length -%}
        {%- do exceptions.raise_compiler_error("UnionByName: got " ~ (relations | length) ~ " input tables but " ~ (schemas | length) ~ " column lists. Each input table needs exactly one column list, in the same order.") -%}
    {%- endif -%}

    {# Step 2: Capture column names AND build norm→actual dict per relation #}
    {%- set columns_per_relation = [] -%}
    {%- set norm_lookup_per_relation = [] -%}
    {%- for schema_blob in schemas -%}
        {%- if schema_blob is string -%}
            {%- set parsed = fromjson(schema_blob) -%}
        {%- else -%}
            {%- set parsed = schema_blob -%}
        {%- endif -%}

        {%- set input_name = relations[loop.index0] -%}
        {%- set col_list = [] -%}
        {%- set norm_dict = {} -%}
        {%- for f in parsed -%}
            {%- if (f.name | lower) in norm_dict -%}
                {%- do exceptions.raise_compiler_error("UnionByName: input '" ~ input_name ~ "' has columns '" ~ norm_dict[f.name | lower] ~ "' and '" ~ f.name ~ "' whose names differ only by letter case. Union By Name matches column names ignoring case, so rename one of them before this step.") -%}
            {%- endif -%}
            {%- do col_list.append(f.name) -%}
            {%- do norm_dict.update({f.name | lower: f.name}) -%}
        {%- endfor -%}
        {%- do columns_per_relation.append(col_list) -%}
        {%- do norm_lookup_per_relation.append(norm_dict) -%}
    {%- endfor -%}

    {# Step 3: Normalize column names and preserve original for final SELECT #}
    {%- set norm_to_original = {} -%}
    {%- set final_columns = [] -%}
    {%- for col in columns_per_relation[0] -%}
        {%- set norm = col | lower -%}
        {%- if norm not in norm_to_original -%}
            {%- do norm_to_original.update({norm: col}) -%}
            {%- do final_columns.append(norm) -%}
        {%- endif -%}
    {%- endfor -%}

    {# Step 4: Merge schema column names #}
    {%- if missingColumnOps == 'allowMissingColumns' -%}
        {%- for other_cols in columns_per_relation[1:] -%}
            {%- for c in other_cols -%}
                {%- set norm = c | lower -%}
                {%- if norm not in norm_to_original -%}
                    {%- do norm_to_original.update({norm: c}) -%}
                    {%- do final_columns.append(norm) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endfor -%}

    {%- elif missingColumnOps == 'nameBasedUnionOperation' -%}
        {%- for idx in range(1, columns_per_relation | length) -%}
            {%- set cur_lookup = norm_lookup_per_relation[idx] -%}
            {%- set extra = [] -%}
            {%- set missing = [] -%}
            {%- for c in columns_per_relation[idx] -%}
                {%- if c | lower not in norm_to_original -%}
                    {%- do extra.append(c | lower) -%}
                {%- endif -%}
            {%- endfor -%}
            {%- for c in final_columns if c not in cur_lookup -%}
                {%- do missing.append(c) -%}
            {%- endfor -%}
            {%- if extra or missing -%}
                {{ exceptions.raise_compiler_error(
                    "Column mismatch between first relation and relation "
                    ~ (idx + 1) ~ ". Extra: " ~ extra | join(', ')
                    ~ " | Missing: " ~ missing | join(', ')
                ) }}
            {%- endif -%}
        {%- endfor -%}

    {%- else -%}
        {{ exceptions.raise_compiler_error("Unsupported missingColumnOps value: " ~ missingColumnOps) }}
    {%- endif -%}

    {# Step 5: Pre-build ALL string fragments — zero concat in the hot loop #}
    {%- set bt = '"' -%}

    {%- set null_expr = {} -%}
    {%- for norm in final_columns -%}
        {%- do null_expr.update({norm: "null as " ~ bt ~ norm_to_original[norm] ~ bt}) -%}
    {%- endfor -%}

    {%- set actual_expr_per_rel = [] -%}
    {%- for idx in range(relations | length) -%}
        {%- set cur_lookup = norm_lookup_per_relation[idx] -%}
        {%- set expr = {} -%}
        {%- for norm in cur_lookup -%}
            {%- if norm in norm_to_original -%}
                {%- do expr.update({norm: bt ~ cur_lookup[norm] ~ bt ~ " as " ~ bt ~ norm_to_original[norm] ~ bt}) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do actual_expr_per_rel.append(expr) -%}
    {%- endfor -%}

    {# Step 6: Assemble SELECTs — inner loop is pure lookups, zero ~ concat #}
    {%- set selects = [] -%}
    {%- for idx in range(relations | length) -%}
        {%- set rel_expr = actual_expr_per_rel[idx] -%}
        {%- set parts = [] -%}
        {%- for norm in final_columns -%}
            {%- if norm in rel_expr -%}
                {%- do parts.append(rel_expr[norm]) -%}
            {%- else -%}
                {%- do parts.append(null_expr[norm]) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do selects.append("select " ~ parts | join(', ') ~ " from " ~ relations[idx]) -%}
    {%- endfor -%}

    with union_query as (
        {{ selects | join('\nunion all\n') }}
    )
    select * from union_query

{%- endmacro %}

{% macro duckdb__UnionByName(relation_name,
                     schemas,
                     missingColumnOps='allowMissingColumns') -%}

    {# Step 1: Normalize relation list #}
    {%- if relation_name is string -%}
        {%- set relations = relation_name.split(',') | map('trim') | list -%}
    {%- else -%}
        {%- set relations = relation_name | list -%}
    {%- endif -%}

    {%- if relations | length != schemas | length -%}
        {%- do exceptions.raise_compiler_error("UnionByName: got " ~ (relations | length) ~ " input tables but " ~ (schemas | length) ~ " column lists. Each input table needs exactly one column list, in the same order.") -%}
    {%- endif -%}

    {# Step 2: Capture column names AND build norm→actual dict per relation #}
    {%- set columns_per_relation = [] -%}
    {%- set norm_lookup_per_relation = [] -%}
    {%- for schema_blob in schemas -%}
        {%- if schema_blob is string -%}
            {%- set parsed = fromjson(schema_blob) -%}
        {%- else -%}
            {%- set parsed = schema_blob -%}
        {%- endif -%}

        {%- set input_name = relations[loop.index0] -%}
        {%- set col_list = [] -%}
        {%- set norm_dict = {} -%}
        {%- for f in parsed -%}
            {%- if (f.name | lower) in norm_dict -%}
                {%- do exceptions.raise_compiler_error("UnionByName: input '" ~ input_name ~ "' has columns '" ~ norm_dict[f.name | lower] ~ "' and '" ~ f.name ~ "' whose names differ only by letter case. Union By Name matches column names ignoring case, so rename one of them before this step.") -%}
            {%- endif -%}
            {%- do col_list.append(f.name) -%}
            {%- do norm_dict.update({f.name | lower: f.name}) -%}
        {%- endfor -%}
        {%- do columns_per_relation.append(col_list) -%}
        {%- do norm_lookup_per_relation.append(norm_dict) -%}
    {%- endfor -%}

    {# Step 3: Normalize names #}
    {%- set norm_to_original = {} -%}
    {%- set final_columns = [] -%}
    {%- for col in columns_per_relation[0] -%}
        {%- set norm = col | lower -%}
        {%- if norm not in norm_to_original -%}
            {%- do norm_to_original.update({norm: col}) -%}
            {%- do final_columns.append(norm) -%}
        {%- endif -%}
    {%- endfor -%}

    {# Step 4: Handle missing column ops #}
    {%- if missingColumnOps == 'allowMissingColumns' -%}
        {%- for other_cols in columns_per_relation[1:] -%}
            {%- for c in other_cols -%}
                {%- set norm = c | lower -%}
                {%- if norm not in norm_to_original -%}
                    {%- do norm_to_original.update({norm: c}) -%}
                    {%- do final_columns.append(norm) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endfor -%}

    {%- elif missingColumnOps == 'nameBasedUnionOperation' -%}
        {%- for idx in range(1, columns_per_relation | length) -%}
            {%- set cur_lookup = norm_lookup_per_relation[idx] -%}
            {%- set extra = [] -%}
            {%- set missing = [] -%}
            {%- for c in columns_per_relation[idx] -%}
                {%- if c | lower not in norm_to_original -%}
                    {%- do extra.append(c | lower) -%}
                {%- endif -%}
            {%- endfor -%}
            {%- for c in final_columns if c not in cur_lookup -%}
                {%- do missing.append(c) -%}
            {%- endfor -%}
            {%- if extra or missing -%}
                {{ exceptions.raise_compiler_error(
                    "Column mismatch between first relation and relation "
                    ~ (idx + 1) ~ ". Extra: " ~ extra | join(', ')
                    ~ " | Missing: " ~ missing | join(', ')
                ) }}
            {%- endif -%}
        {%- endfor -%}

    {%- else -%}
        {{ exceptions.raise_compiler_error("Unsupported missingColumnOps value: " ~ missingColumnOps) }}
    {%- endif -%}

    {# Step 5: Pre-build ALL string fragments — zero concat in the hot loop #}
    {%- set null_expr = {} -%}
    {%- for norm in final_columns -%}
        {%- do null_expr.update({norm: "null as " ~ norm_to_original[norm]}) -%}
    {%- endfor -%}

    {%- set actual_expr_per_rel = [] -%}
    {%- for idx in range(relations | length) -%}
        {%- set cur_lookup = norm_lookup_per_relation[idx] -%}
        {%- set expr = {} -%}
        {%- for norm in cur_lookup -%}
            {%- if norm in norm_to_original -%}
                {%- do expr.update({norm: cur_lookup[norm] ~ " as " ~ norm_to_original[norm]}) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do actual_expr_per_rel.append(expr) -%}
    {%- endfor -%}

    {# Step 6: Assemble SELECTs — inner loop is pure lookups, zero ~ concat #}
    {%- set selects = [] -%}
    {%- for idx in range(relations | length) -%}
        {%- set rel_expr = actual_expr_per_rel[idx] -%}
        {%- set parts = [] -%}
        {%- for norm in final_columns -%}
            {%- if norm in rel_expr -%}
                {%- do parts.append(rel_expr[norm]) -%}
            {%- else -%}
                {%- do parts.append(null_expr[norm]) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do selects.append("select " ~ parts | join(', ') ~ " from " ~ relations[idx]) -%}
    {%- endfor -%}

    with union_query as (
        {{ selects | join('\nunion all\n') }}
    )
    select * from union_query

{%- endmacro %}
