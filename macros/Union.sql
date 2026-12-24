{#
  Union Macro Gem
  ===============

  Stacks the rows of two or more inputs. Columns line up by name, by position or as mapped by hand; columns an input
  lacks are left empty (or dropped, or stop the run); duplicates can be removed and a column can name each row's input.

  Parameters (one entry per input port, in port order, for the first four):
    - relation_name (list): the relation each input reads (a CTE name in the model).
    - labels (list): the upstream gem's label per input: the value of the source column.
    - schemas (list): each input's columns, JSON '[{"name": .., "dataType": ..}]' (or the list itself), from the gem's
      input ports. Used when the columns aren't read at run time.
    - slugs (list): each input port's slug; stackOrder and columnMapping refer to ports by slug.
    - columnMatch: 'name' | 'position' | 'manual'.
    - keepColumns: 'all' (missing columns are NULL) | 'common' (only columns every input has). Not used by 'manual'.
    - onMismatch: 'warn' (log the missing columns) | 'ignore' | 'error' (stop the run). Not used by 'manual'.
    - columnMapping (list): 'manual' only: [{'output': name, 'sources': {<slug>: column or ''}}]; '' is NULL.
    - stackOrder (list): slugs in stacking order; [] = port order. Ports it misses follow in port order.
    - preserveDuplicates (bool): true = UNION ALL; false removes duplicate rows (UNION / UNION DISTINCT).
    - sourceColumnName (string): the name of the column holding each row's input label; '' = no such column.
    - dynamicColumns (bool): read each input's columns when the model runs (adapter.get_columns_in_relation on the
      planner's relation), instead of the schemas argument.
    - input_relations (keyword, list or none): set by Prophecy's planner, one entry per input port: the split input
      as a relation (written unquoted, e.g. input_relations=[ref('m__in0'), ref('m__in1')]), or none for a port that
      isn't split. Left out of the call when nothing is split.

  SQL per warehouse:
    | mode                        | Snowflake / DuckDB           | BigQuery                          | Databricks   |
    | name, all, warn/ignore      | UNION [ALL] BY NAME (*)      | FULL UNION ALL|DISTINCT BY NAME   | projections  |
    | name, all, error            | check + UNION [ALL] BY NAME (*) | UNION ALL|DISTINCT BY NAME     | check + proj |
    | name, common                | projections                  | INNER UNION ALL|DISTINCT BY NAME  | projections  |
    | position, error             | SELECT * ... UNION [ALL] (BigQuery UNION ALL|DISTINCT), everywhere              |
    | position, warn/ignore       | projections (NULL pad for all, truncate for common), everywhere                 |
    | manual                      | projections from columnMapping, everywhere                                      |
    (*) Snowflake: projections when the inputs spell a column differently in case (ID, "id"), since its BY NAME keeps
    those apart; DuckDB's BY NAME already matches them.
    Projections: names match case-insensitively; the first input's columns come first, then new ones in first-seen
    order with first-seen casing; NULL where an input lacks a column; no casts.

  Adapter Support:
    - default__ (Databricks), snowflake__, bigquery__, duckdb__ (all render with union_render and a dialect)

  Macro Call Example:
    {{ prophecy_basics.Union(['orders_2023', 'orders_2024'], ['Orders 2023', 'Orders 2024'],
         ['[{"name": "id", "dataType": "Integer"}]', '[{"name": "ID", "dataType": "Integer"}, {"name": "x", "dataType": "String"}]'],
         ['in0', 'in1'], 'name', 'all', 'warn', [], [], true, 'source', true) }}
    With split inputs (the planner's): ..., 'source', true, input_relations=[ref('m__in0'), ref('m__in1')]) }}

  Resolved query (Databricks):
    SELECT `id` AS `id`, NULL AS `x`, 'Orders 2023' AS `source` FROM orders_2023
    UNION ALL SELECT `ID` AS `id`, `x` AS `x`, 'Orders 2024' AS `source` FROM orders_2024
#}
{% macro Union(relation_name,
        labels=[],
        schemas=[],
        slugs=[],
        columnMatch='name',
        keepColumns='all',
        onMismatch='warn',
        columnMapping=[],
        stackOrder=[],
        preserveDuplicates=true,
        sourceColumnName='',
        dynamicColumns=true,
        input_relations=none) -%}
    {{ return(adapter.dispatch('Union', 'prophecy_basics')(relation_name, labels, schemas, slugs, columnMatch,
        keepColumns, onMismatch, columnMapping, stackOrder, preserveDuplicates, sourceColumnName, dynamicColumns,
        input_relations=input_relations)) }}
{%- endmacro %}

{% macro default__Union(relation_name, labels=[], schemas=[], slugs=[], columnMatch='name', keepColumns='all', onMismatch='warn', columnMapping=[], stackOrder=[], preserveDuplicates=true, sourceColumnName='', dynamicColumns=true, input_relations=none) -%}
    {{ return(prophecy_basics.union_render('databricks', relation_name, labels, schemas, slugs, columnMatch, keepColumns, onMismatch, columnMapping, stackOrder, preserveDuplicates, sourceColumnName, dynamicColumns, input_relations)) }}
{%- endmacro %}

{% macro snowflake__Union(relation_name, labels=[], schemas=[], slugs=[], columnMatch='name', keepColumns='all', onMismatch='warn', columnMapping=[], stackOrder=[], preserveDuplicates=true, sourceColumnName='', dynamicColumns=true, input_relations=none) -%}
    {{ return(prophecy_basics.union_render('snowflake', relation_name, labels, schemas, slugs, columnMatch, keepColumns, onMismatch, columnMapping, stackOrder, preserveDuplicates, sourceColumnName, dynamicColumns, input_relations)) }}
{%- endmacro %}

{% macro bigquery__Union(relation_name, labels=[], schemas=[], slugs=[], columnMatch='name', keepColumns='all', onMismatch='warn', columnMapping=[], stackOrder=[], preserveDuplicates=true, sourceColumnName='', dynamicColumns=true, input_relations=none) -%}
    {{ return(prophecy_basics.union_render('bigquery', relation_name, labels, schemas, slugs, columnMatch, keepColumns, onMismatch, columnMapping, stackOrder, preserveDuplicates, sourceColumnName, dynamicColumns, input_relations)) }}
{%- endmacro %}

{% macro duckdb__Union(relation_name, labels=[], schemas=[], slugs=[], columnMatch='name', keepColumns='all', onMismatch='warn', columnMapping=[], stackOrder=[], preserveDuplicates=true, sourceColumnName='', dynamicColumns=true, input_relations=none) -%}
    {{ return(prophecy_basics.union_render('duckdb', relation_name, labels, schemas, slugs, columnMatch, keepColumns, onMismatch, columnMapping, stackOrder, preserveDuplicates, sourceColumnName, dynamicColumns, input_relations)) }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- helpers #}

{# A string literal, escaped as the warehouse reads strings (Databricks joins 'a''b' into 'ab', so it gets \'). #}
{% macro union_string(d, raw) -%}
    {%- set s = raw ~ '' -%}
    {%- if d in ['databricks', 'bigquery'] -%}
        {{ return("'" ~ (s | replace('\\', '\\\\') | replace("'", "\\'") | replace('\n', '\\n') | replace('\r', '\\r')) ~ "'") }}
    {%- elif d == 'snowflake' -%}
        {{ return("'" ~ (s | replace('\\', '\\\\') | replace("'", "''")) ~ "'") }}
    {%- endif -%}
    {{ return("'" ~ (s | replace("'", "''")) ~ "'") }}
{%- endmacro %}

{# A quoted column name. adapter.quote doesn't escape the quote character, so a name holding one would end the quoting. #}
{% macro union_quote(d, name) -%}
    {%- set n = name ~ '' -%}
    {%- if d == 'databricks' -%}
        {{ return('`' ~ (n | replace('`', '``')) ~ '`') }}
    {%- elif d == 'bigquery' -%}
        {{ return('`' ~ (n | replace('\\', '\\\\') | replace('`', '\\`')) ~ '`') }}
    {%- endif -%}
    {{ return('"' ~ (n | replace('"', '""')) ~ '"') }}
{%- endmacro %}

{# The column names of a schema argument: JSON text, a list of {name} fields, or {"fields": [...]}. #}
{% macro union_schema_names(schema) -%}
    {%- set parsed = schema -%}
    {%- if parsed is string -%}
        {%- set parsed = fromjson(parsed) if parsed | trim != '' else [] -%}
    {%- endif -%}
    {%- if parsed is mapping -%}
        {%- set parsed = parsed.get('fields', []) -%}
    {%- endif -%}
    {%- set names = [] -%}
    {%- for f in (parsed or []) -%}
        {%- if f is mapping and f.get('name') is not none -%}
            {%- do names.append(f.get('name') ~ '') -%}
        {%- elif f is string -%}
            {%- do names.append(f) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(names) }}
{%- endmacro %}

{# The columns of input i: read from the planner's relation when the model runs, else from the schemas argument. #}
{% macro union_columns(i, schemas, dynamicColumns, input_relations) -%}
    {%- set rel = input_relations[i] if i < input_relations | length else none -%}
    {%- if dynamicColumns and execute and rel is not none and (rel ~ '') | trim != '' -%}
        {%- set names = [] -%}
        {%- for c in adapter.get_columns_in_relation(rel) -%}
            {%- do names.append(c.name ~ '') -%}
        {%- endfor -%}
        {{ return(names) }}
    {%- endif -%}
    {{ return(prophecy_basics.union_schema_names(schemas[i] if i < schemas | length else [])) }}
{%- endmacro %}

{# Output columns by name: [{'name', 'cols': {input position: its column}}], first-seen order and casing. #}
{% macro union_by_name(columns, keepColumns) -%}
    {%- set outputs = [] -%}
    {%- set by_key = {} -%}
    {%- for cols in columns -%}
        {%- set k_input = loop.index0 -%}
        {%- for c in cols -%}
            {%- set key = c | lower -%}
            {%- if key not in by_key -%}
                {%- set entry = {'name': c, 'cols': {}} -%}
                {%- do by_key.update({key: entry}) -%}
                {%- do outputs.append(entry) -%}
            {%- endif -%}
            {%- if k_input not in by_key[key].cols -%}
                {%- do by_key[key].cols.update({k_input: c}) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- if keepColumns == 'common' -%}
        {%- set common = [] -%}
        {%- for o in outputs if o.cols | length == columns | length -%}
            {%- do common.append(o) -%}
        {%- endfor -%}
        {{ return(common) }}
    {%- endif -%}
    {{ return(outputs) }}
{%- endmacro %}

{# True when inputs spell a column differently in case only (ID in one, id in another). False when an input has two
   such columns itself: the projections would merge them, so the warehouse's BY NAME keeps them as they are. #}
{% macro union_case_clash(columns) -%}
    {%- set first = {} -%}
    {%- set found = {'clash': false, 'within': false} -%}
    {%- for cols in columns -%}
        {%- set own = {} -%}
        {%- for c in cols -%}
            {%- set key = c | lower -%}
            {%- if key in own and own[key] != c -%}{%- do found.update({'within': true}) -%}{%- endif -%}
            {%- do own.update({key: c}) -%}
            {%- if key not in first -%}
                {%- do first.update({key: c}) -%}
            {%- elif first[key] != c -%}
                {%- do found.update({'clash': true}) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(found.clash and not found.within) }}
{%- endmacro %}

{# Output columns by position: a position's name comes from the first input that has it. #}
{% macro union_by_position(columns, keepColumns) -%}
    {%- set widths = [] -%}
    {%- for cols in columns -%}{%- do widths.append(cols | length) -%}{%- endfor -%}
    {%- set width = (widths | min) if keepColumns == 'common' else (widths | max) -%}
    {%- set outputs = [] -%}
    {%- for k in range(width) -%}
        {%- set entry = {'name': none, 'cols': {}} -%}
        {%- for cols in columns -%}
            {%- if k < cols | length -%}
                {%- if entry.name is none -%}{%- do entry.update({'name': cols[k]}) -%}{%- endif -%}
                {%- do entry.cols.update({loop.index0: cols[k]}) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- do outputs.append(entry) -%}
    {%- endfor -%}
    {{ return(outputs) }}
{%- endmacro %}

{# The set operator between two branches. #}
{% macro union_operator(d, preserveDuplicates, by_name='') -%}
    {%- if d == 'bigquery' -%}
        {{ return(by_name ~ ('UNION ALL' if preserveDuplicates else 'UNION DISTINCT')) }}
    {%- endif -%}
    {{ return('UNION ALL' if preserveDuplicates else 'UNION') }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- the query #}

{% macro union_render(d, relation_name, labels, schemas, slugs, columnMatch, keepColumns, onMismatch, columnMapping, stackOrder, preserveDuplicates, sourceColumnName, dynamicColumns, input_relations) -%}
    {%- set relations = relation_name if (relation_name is iterable and relation_name is not string) else [relation_name] -%}
    {%- set labels = labels or [] -%}
    {%- set schemas = schemas or [] -%}
    {%- set columnMatch = columnMatch or 'name' -%}
    {%- set keepColumns = keepColumns or 'all' -%}
    {%- set onMismatch = onMismatch or 'warn' -%}
    {%- set columnMapping = columnMapping or [] -%}
    {%- set preserveDuplicates = preserveDuplicates is none or preserveDuplicates -%}
    {%- set source = (sourceColumnName or '') ~ '' -%}
    {%- set input_relations = input_relations if (input_relations is iterable and input_relations is not string) else [] -%}
    {%- if relations | length < 2 -%}
        {{- return(prophecy_basics.gem_config_error('Union: connect at least two inputs.')) -}}
    {%- endif -%}

    {#- each input: its relation, label and slug; then the stacking order -#}
    {%- set inputs = [] -%}
    {%- for r in relations -%}
        {%- set i = loop.index0 -%}
        {%- set slug = (slugs[i] if slugs and i < slugs | length else 'in' ~ i) ~ '' -%}
        {%- set label = (labels[i] if i < labels | length and labels[i] else r) ~ '' -%}
        {%- do inputs.append({'index': i, 'relation': r, 'label': label, 'slug': slug}) -%}
    {%- endfor -%}
    {%- set ordered = [] -%}
    {%- set placed = [] -%}
    {%- for s in (stackOrder or []) -%}
        {%- for x in inputs if x.slug == (s ~ '') and x.index not in placed -%}
            {%- do ordered.append(x) -%}
            {%- do placed.append(x.index) -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- for x in inputs if x.index not in placed -%}
        {%- do ordered.append(x) -%}
    {%- endfor -%}

    {%- set op = prophecy_basics.union_operator(d, preserveDuplicates) -%}

    {#- Manually: one projection per input from the mapping -#}
    {%- if columnMatch == 'manual' -%}
        {%- if columnMapping | length == 0 -%}
            {{- return(prophecy_basics.gem_config_error('Union: add at least one output column to the mapping.')) -}}
        {%- endif -%}
        {%- set branches = [] -%}
        {%- for x in ordered -%}
            {%- set items = [] -%}
            {%- for row in columnMapping -%}
                {%- set col = ((row.get('sources') or {}).get(x.slug) or '') ~ '' -%}
                {%- do items.append((prophecy_basics.union_quote(d, col) if col != '' else 'NULL') ~ ' AS ' ~ prophecy_basics.union_quote(d, row.get('output') ~ '')) -%}
            {%- endfor -%}
            {%- if source != '' -%}
                {%- do items.append(prophecy_basics.union_string(d, x.label) ~ ' AS ' ~ prophecy_basics.union_quote(d, source)) -%}
            {%- endif -%}
            {%- do branches.append('SELECT ' ~ items | join(', ') ~ ' FROM ' ~ x.relation) -%}
        {%- endfor -%}
        {{ return(branches | join('\n' ~ op ~ ' ')) }}
    {%- endif -%}

    {#- which modes need each input's column list on this warehouse -#}
    {%- set by_name = columnMatch != 'position' -%}
    {%- set native_by_name = by_name and (
            (d in ['snowflake', 'duckdb'] and keepColumns == 'all')
            or d == 'bigquery') -%}
    {%- set native_positional = (not by_name) and onMismatch == 'error' -%}
    {%- set check = by_name and onMismatch == 'error' and d != 'bigquery' -%}
    {%- set needs_columns = (not native_by_name and not native_positional) or check -%}
    {#- Snowflake's BY NAME keeps names that differ only in case apart (ID and "id"), so read the columns when they
        are known: such inputs are lined up by the projections instead, as on the other warehouses -#}
    {%- set case_check = native_by_name and d == 'snowflake' -%}
    {%- set columns = [] -%}
    {%- if needs_columns or case_check or (onMismatch == 'warn' and not native_positional) -%}
        {%- for x in ordered -%}
            {%- do columns.append(prophecy_basics.union_columns(x.index, schemas, dynamicColumns, input_relations)) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- set unknown = [] -%}
    {%- for k in range(columns | length) -%}
        {%- if columns[k] | length == 0 -%}{%- do unknown.append(ordered[k].label) -%}{%- endif -%}
    {%- endfor -%}
    {%- if needs_columns and unknown -%}
        {%- if execute -%}
            {%- do exceptions.raise_compiler_error("Union: the columns of input '" ~ unknown | join("', '")
                ~ "' are unknown. Click Infer Schema so the input ports show their columns, or turn on Include new input columns.") -%}
        {%- endif -%}
        {#- dbt parse: any valid query will do -#}
        {%- set needs_columns = false -%}
        {%- set check = false -%}
        {%- set native_positional = true -%}
        {%- set native_by_name = false -%}
    {%- endif -%}

    {%- if case_check and native_by_name and columns | length == ordered | length and not unknown
            and prophecy_basics.union_case_clash(columns) -%}
        {%- set native_by_name = false -%}
    {%- endif -%}

    {#- what each input lacks (By name: against all columns; By position: its width) -#}
    {%- set problems = [] -%}
    {%- if columns | length == ordered | length and not unknown and (check or onMismatch == 'warn') -%}
        {%- if by_name -%}
            {%- set all_columns = prophecy_basics.union_by_name(columns, 'all') -%}
            {%- for x in ordered -%}
                {%- set k = loop.index0 -%}
                {%- set lacks = [] -%}
                {%- for o in all_columns if k not in o.cols -%}{%- do lacks.append(o.name) -%}{%- endfor -%}
                {%- if lacks -%}
                    {%- do problems.append("input '" ~ x.label ~ "' is missing " ~ lacks | join(', ')) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- else -%}
            {%- set widths = [] -%}
            {%- for cols in columns -%}{%- do widths.append(cols | length) -%}{%- endfor -%}
            {%- for k in range(ordered | length) -%}
                {%- if widths[k] < widths | max -%}
                    {%- do problems.append("input '" ~ ordered[k].label ~ "' has " ~ widths[k] ~ ' of ' ~ (widths | max) ~ ' columns') -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endif -%}
    {%- if check and problems -%}
        {{- return(prophecy_basics.gem_config_error('Union: ' ~ problems | join('; '))) -}}
    {%- endif -%}
    {%- if onMismatch == 'warn' and problems and execute -%}
        {%- do log('Union: the inputs have different columns: ' ~ problems | join('; '), info=true) -%}
    {%- endif -%}

    {#- native forms: the warehouse lines the columns up -#}
    {%- if native_by_name or native_positional -%}
        {%- set branches = [] -%}
        {%- for x in ordered -%}
            {%- set extra = (', ' ~ prophecy_basics.union_string(d, x.label) ~ ' AS ' ~ prophecy_basics.union_quote(d, source)) if source != '' else '' -%}
            {%- do branches.append('SELECT *' ~ extra ~ ' FROM ' ~ x.relation) -%}
        {%- endfor -%}
        {%- if native_positional -%}
            {{ return(branches | join('\n' ~ op ~ ' ')) }}
        {%- endif -%}
        {%- if d == 'bigquery' -%}
            {#- strict BY NAME stops the run on a mismatch; INNER keeps the common columns; FULL pads with NULL -#}
            {%- set kind = '' if onMismatch == 'error' else ('INNER ' if keepColumns == 'common' else 'FULL ') -%}
            {{ return(branches | join('\n' ~ prophecy_basics.union_operator(d, preserveDuplicates, kind) ~ ' BY NAME ')) }}
        {%- endif -%}
        {{ return(branches | join('\n' ~ op ~ ' BY NAME ')) }}
    {%- endif -%}

    {#- projections -#}
    {%- set outputs = prophecy_basics.union_by_name(columns, keepColumns) if by_name else prophecy_basics.union_by_position(columns, keepColumns) -%}
    {%- if outputs | length == 0 -%}
        {{- return(prophecy_basics.gem_config_error('Union: the inputs have no column in common.')) -}}
    {%- endif -%}
    {%- set branches = [] -%}
    {%- for x in ordered -%}
        {%- set k = loop.index0 -%}
        {%- set items = [] -%}
        {%- for o in outputs -%}
            {%- do items.append((prophecy_basics.union_quote(d, o.cols[k]) if k in o.cols else 'NULL') ~ ' AS ' ~ prophecy_basics.union_quote(d, o.name)) -%}
        {%- endfor -%}
        {%- if source != '' -%}
            {%- do items.append(prophecy_basics.union_string(d, x.label) ~ ' AS ' ~ prophecy_basics.union_quote(d, source)) -%}
        {%- endif -%}
        {%- do branches.append('SELECT ' ~ items | join(', ') ~ ' FROM ' ~ x.relation) -%}
    {%- endfor -%}
    {{ return(branches | join('\n' ~ op ~ ' ')) }}
{%- endmacro %}
