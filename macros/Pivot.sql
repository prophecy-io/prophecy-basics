{#
  Pivot Macro Gem
  ===============

  Turns the values of one or more columns into output columns (Excel-style pivot table): Rows group the output,
  Columns fields give the new columns (their values, fixed or read from the data), Values are the calculations
  in each cell. The properties are those of the native Pivot v2 gem, passed as Jinja lists and dicts.

  Parameters:
    - relation_name (list): the gem's input (a CTE name in the model).
    - schema (list): the input's columns, [{'name': .., 'dataType': ..}], filled in by the gem from its input port.
      It gives the type of each pivot / filter column (how values are written) and the columns of Rows `*`.
    - rows (list): Rows, [{'expression': {'expression': '<sql>'}, 'alias': ..}]; [`*`] = every other input column.
    - columns (list): Columns fields, [{'column': <expr>, 'valuesMode': 'all' | 'fixed', 'values': [<expr>]}].
      Values are raw ('Q1', not "'Q1'"); a value's alias is its output name. An empty value ('') is named empty.
    - values (list): calculations, [{'calculation': 'sum', 'column': <expr>, 'expression': <expr, custom>, 'alias': ..}].
    - filters (list): [{'column': <expr>, 'values': ['raw', ..]}]: keep rows whose column is one of the values.
    - separator (string): the separator of concat.
    - output (dict): grandTotals, columnNames ('value_calc' | 'calc_value' | none = Automatic), nameSeparator,
      safeNames, emptyCells ('zero' | 'value' | none), emptyValue, nativeNames (true: set by the upgrade of an old
      native Pivot; on Snowflake the Automatic names stay those native PIVOT gives, e.g. 'Q1', else they are
      upper-case names without quotes, e.g. Q1_SUM_AMOUNT, written bare when they can be).
    - input_relations (keyword, list or none): set by Prophecy's planner, one entry per input port: the split input
      as a relation (written unquoted, e.g. input_relations=[ref('pipeline__r1'), none]), or none for a port that
      isn't split. Left out of the call when nothing is split. With "All values", run_query reads the distinct
      values from the first entry.

  Forms:
    - native PIVOT ... IN (...), for the settings the old Pivot gem had (one Columns field with fixed values,
      no filters, no grand totals, Automatic names, no fill; Snowflake: Rows `*`, one value and output.nativeNames;
      others: explicit Rows and one value column). It gives the column names the old gem gave.
    - conditional aggregation, SUM(CASE WHEN <col> = <value> THEN <x> END), with GROUPING SETS for grand totals.
    - "All values": the distinct values are read when the model runs (run_query over input_relations[0], else the
      gem's input as written), then the conditional form is written over them. Before execute (dbt parse) and
      when the input has no values, one column named no_values.

  Adapter Support:
    - default__ (Databricks), bigquery__, snowflake__, duckdb__ (all render with pivot_render and a dialect)

  Macro Call Example:
    {{ prophecy_basics.Pivot(['in0'], [{'name': 'region', 'dataType': 'String'}, {'name': 'quarter', 'dataType': 'String'},
         {'name': 'amount', 'dataType': 'Integer'}],
         [{'expression': {'expression': 'region'}}],
         [{'column': {'expression': {'expression': 'quarter'}}, 'valuesMode': 'fixed',
           'values': [{'expression': {'expression': 'Q1'}}, {'expression': {'expression': 'Q2'}}]}],
         [{'calculation': 'sum', 'column': {'expression': {'expression': 'amount'}}}],
         [], ', ', {'grandTotals': false}) }}
    With a split input (the planner's): ..., {'grandTotals': false}, input_relations=[ref('pipeline__r1')]) }}

  Resolved query (Databricks):
    SELECT * FROM (SELECT region, quarter, amount FROM in0) PIVOT (SUM(amount) FOR quarter IN ('Q1', 'Q2'))
#}
{% macro Pivot(relation_name,
        schema=[],
        rows=[],
        columns=[],
        values=[],
        filters=[],
        separator=', ',
        output={},
        input_relations=none) -%}
    {{ return(adapter.dispatch('Pivot', 'prophecy_basics')(relation_name, schema, rows, columns, values,
        filters, separator, output, input_relations=input_relations)) }}
{%- endmacro %}

{% macro default__Pivot(relation_name, schema=[], rows=[], columns=[], values=[], filters=[], separator=', ', output={}, input_relations=none) -%}
    {{ return(prophecy_basics.pivot_render('databricks', relation_name, schema, rows, columns, values, filters, separator, output, input_relations)) }}
{%- endmacro %}

{% macro bigquery__Pivot(relation_name, schema=[], rows=[], columns=[], values=[], filters=[], separator=', ', output={}, input_relations=none) -%}
    {{ return(prophecy_basics.pivot_render('bigquery', relation_name, schema, rows, columns, values, filters, separator, output, input_relations)) }}
{%- endmacro %}

{% macro snowflake__Pivot(relation_name, schema=[], rows=[], columns=[], values=[], filters=[], separator=', ', output={}, input_relations=none) -%}
    {{ return(prophecy_basics.pivot_render('snowflake', relation_name, schema, rows, columns, values, filters, separator, output, input_relations)) }}
{%- endmacro %}

{% macro duckdb__Pivot(relation_name, schema=[], rows=[], columns=[], values=[], filters=[], separator=', ', output={}, input_relations=none) -%}
    {{ return(prophecy_basics.pivot_render('duckdb', relation_name, schema, rows, columns, values, filters, separator, output, input_relations)) }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- small helpers #}

{# The SQL text of an expression map ({'expression': {'expression': '<sql>'}}), or of a plain string. #}
{% macro pivot_txt(e) -%}
    {%- if e is none -%}
        {{ return('') }}
    {%- elif e is mapping -%}
        {%- set inner = e.get('expression') -%}
        {%- if inner is mapping -%}
            {{ return(((inner.get('expression') or '') ~ '') | trim) }}
        {%- elif inner is none -%}
            {{ return('') }}
        {%- else -%}
            {{ return((inner ~ '') | trim) }}
        {%- endif -%}
    {%- else -%}
        {{ return((e ~ '') | trim) }}
    {%- endif -%}
{%- endmacro %}

{# An expression map's alias when it has one, else none. #}
{% macro pivot_alias(e) -%}
    {%- if e is mapping and e.get('alias') is not none and (e.get('alias') ~ '') | trim != '' -%}
        {{ return(e.get('alias') ~ '') }}
    {%- endif -%}
    {{ return(none) }}
{%- endmacro %}

{# A quoted name without its quotes. #}
{% macro pivot_unquote(n) -%}
    {%- set t = (n ~ '') | trim -%}
    {%- if t | length >= 2 and ((t[0] == '`' and t[-1] == '`') or (t[0] == '"' and t[-1] == '"')) -%}
        {{ return(t[1:-1]) }}
    {%- endif -%}
    {{ return(t) }}
{%- endmacro %}

{% macro pivot_is_plain_column(code) -%}
    {%- set part = '(?:`[^`]+`|"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)' -%}
    {{ return(modules.re.fullmatch(part ~ '(?:\\.' ~ part ~ ')*', code) is not none) }}
{%- endmacro %}

{# A column in a condition: as written when it is a column, in parentheses when it is an expression. #}
{% macro pivot_target(code) -%}
    {%- if prophecy_basics.pivot_is_plain_column(code) -%}
        {{ return(code) }}
    {%- endif -%}
    {{ return('(' ~ code ~ ')') }}
{%- endmacro %}

{# An identifier, quoted as the warehouse quotes it. #}
{% macro pivot_quote(d, name) -%}
    {%- if d == 'databricks' -%}
        {{ return('`' ~ (name | replace('`', '``')) ~ '`') }}
    {%- elif d == 'bigquery' -%}
        {{ return('`' ~ (name | replace('\\', '\\\\') | replace('`', '\\`')) ~ '`') }}
    {%- endif -%}
    {{ return('"' ~ (name | replace('"', '""')) ~ '"') }}
{%- endmacro %}

{# A name as written in SQL: bare when it is a simple identifier, else quoted. #}
{% macro pivot_name(d, name) -%}
    {%- set simple = '[A-Z_][A-Z0-9_]*' if d == 'snowflake' else '[A-Za-z_][A-Za-z0-9_]*' -%}
    {%- if modules.re.fullmatch(simple, name) -%}
        {{ return(name) }}
    {%- endif -%}
    {{ return(prophecy_basics.pivot_quote(d, name)) }}
{%- endmacro %}

{# Whether a name is one of the reserved keywords the old native gems quoted (Prophecy's COMMON_KEYWORDS_PATTERN;
   kept in step with gems/Pivot.py _COMMON_KEYWORDS). #}
{% macro pivot_is_keyword(name) -%}
    {{ return(modules.re.fullmatch('(?i)(?:BY|ON|OR|FOLLOWING|ROWS|UNION|ORDER|IN|AND|AS|WHEN|MINUS|NULL|INTERSECT|BETWEEN|NOT|OF|GROUP|FROM|SELECT|ALL|THEN|EXISTS|CHECK|WHERE|VIEW|ELSE|HAVING|DISTINCT|ANY|IS|CASE|WITH|LIKE|CURRENT|INT|RLIKE|FOR|NUMERIC|NATURAL|EXTRACT|USING)', name) is not none) }}
{%- endmacro %}

{# A name the old native gem wrote: bare when it is a simple identifier (Snowflake upper-cases it), else quoted;
   elsewhere a reserved keyword is quoted too, as the old gem did (`order`). #}
{% macro pivot_native_name(d, name) -%}
    {%- if modules.re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', name) and (d == 'snowflake' or not prophecy_basics.pivot_is_keyword(name)) -%}
        {{ return(name) }}
    {%- endif -%}
    {{ return(prophecy_basics.pivot_quote(d, name)) }}
{%- endmacro %}

{# A Snowflake reserved keyword, which can't be a bare column name. #}
{% macro pivot_is_snowflake_reserved(name) -%}
    {{ return(modules.re.fullmatch('(?i)(?:ACCOUNT|ALL|ALTER|AND|ANY|AS|BETWEEN|BY|CASE|CAST|CHECK|COLUMN|CONNECT|CONNECTION|CONSTRAINT|CREATE|CROSS|CURRENT|CURRENT_DATE|CURRENT_TIME|CURRENT_TIMESTAMP|CURRENT_USER|DATABASE|DELETE|DISTINCT|DROP|ELSE|EXISTS|FALSE|FOLLOWING|FOR|FROM|FULL|GRANT|GROUP|GSCLUSTER|HAVING|ILIKE|IN|INCREMENT|INNER|INSERT|INTERSECT|INTO|IS|ISSUE|JOIN|LATERAL|LEFT|LIKE|LOCALTIME|LOCALTIMESTAMP|MINUS|NATURAL|NOT|NULL|OF|ON|OR|ORDER|ORGANIZATION|QUALIFY|REGEXP|REVOKE|RIGHT|RLIKE|ROW|ROWS|SAMPLE|SCHEMA|SELECT|SET|SOME|START|TABLE|TABLESAMPLE|THEN|TO|TRIGGER|TRUE|TRY_CAST|UNION|UNIQUE|UPDATE|USING|VALUES|VIEW|WHEN|WHENEVER|WHERE|WINDOW|WITH)', name) is not none) }}
{%- endmacro %}

{# A Snowflake Automatic name (upper case) as written: bare when Snowflake reads it unquoted as the same name, so a
   later gem can write it in any case without quotes; else quoted (a value with a space, a leading digit, ...). #}
{% macro pivot_snowflake_cell_name(name) -%}
    {%- if modules.re.fullmatch('[A-Z_][A-Z0-9_$]*', name) and not prophecy_basics.pivot_is_snowflake_reserved(name) -%}
        {{ return(name) }}
    {%- endif -%}
    {{ return(prophecy_basics.pivot_quote('snowflake', name)) }}
{%- endmacro %}

{# A string literal, escaped as the warehouse reads strings (Databricks joins 'a''b' into 'ab', so it gets \'). #}
{% macro pivot_string(d, raw) -%}
    {%- set s = raw ~ '' -%}
    {%- if d == 'databricks' -%}
        {{ return("'" ~ (s | replace('\\', '\\\\') | replace("'", "\\'")) ~ "'") }}
    {%- elif d == 'bigquery' -%}
        {{ return("'" ~ (s | replace('\\', '\\\\') | replace("'", "\\'") | replace('\n', '\\n') | replace('\r', '\\r')) ~ "'") }}
    {%- elif d == 'snowflake' -%}
        {{ return("'" ~ (s | replace('\\', '\\\\') | replace("'", "''")) ~ "'") }}
    {%- endif -%}
    {{ return("'" ~ (s | replace("'", "''")) ~ "'") }}
{%- endmacro %}

{% macro pivot_text_type(d) -%}
    {{ return('STRING' if d in ['databricks', 'bigquery'] else 'VARCHAR') }}
{%- endmacro %}

{# The schema entry a column expression names (`region`, `in0.region`, a quoted name), else none. #}
{% macro pivot_field(schema, column) -%}
    {%- set name = prophecy_basics.pivot_unquote(column) -%}
    {%- set candidates = [name] -%}
    {%- if '.' in name -%}
        {%- do candidates.append(prophecy_basics.pivot_unquote(name.split('.')[-1])) -%}
    {%- endif -%}
    {%- for c in candidates -%}
        {%- for f in (schema or []) -%}
            {%- if f is mapping and (f.get('name') ~ '') | lower == c | lower -%}
                {{ return(f) }}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
    {{ return(none) }}
{%- endmacro %}

{% macro pivot_data_type(f) -%}
    {%- if f is none -%}{{ return('') }}{%- endif -%}
    {%- set t = f.get('dataType') -%}
    {%- if t is mapping -%}{%- set t = t.get('type') -%}{%- endif -%}
    {{ return(((t or '') ~ '') | trim | lower) }}
{%- endmacro %}

{# How a value of a column is written: text, number, boolean, date, timestamp, datetime or unknown. #}
{% macro pivot_kind(schema, column) -%}
    {%- set t = prophecy_basics.pivot_data_type(prophecy_basics.pivot_field(schema, column)) -%}
    {%- if t == '' -%}
        {{ return('unknown') }}
    {%- elif t.startswith('string') or t.startswith('varchar') or t.startswith('char') or t.startswith('text') -%}
        {{ return('text') }}
    {%- elif t in ['integer', 'int', 'long', 'bigint', 'short', 'smallint', 'byte', 'tinyint', 'double', 'float', 'real', 'int64', 'float64']
            or t.startswith('decimal') or t.startswith('numeric') or t.startswith('number') or t.startswith('bignumeric') -%}
        {{ return('number') }}
    {%- elif t in ['boolean', 'bool'] -%}
        {{ return('boolean') }}
    {%- elif t == 'date' -%}
        {{ return('date') }}
    {%- elif t.startswith('datetime') -%}
        {{ return('datetime') }}
    {%- elif t.startswith('timestamp') -%}
        {{ return('timestamp') }}
    {%- endif -%}
    {{ return('unknown') }}
{%- endmacro %}

{# The SQL type of a number or boolean column, for the safe cast of values read when the model runs. #}
{% macro pivot_sql_type(d, schema, column) -%}
    {%- set t = prophecy_basics.pivot_data_type(prophecy_basics.pivot_field(schema, column)) -%}
    {%- if t in ['boolean', 'bool'] -%}
        {{ return('BOOL' if d == 'bigquery' else 'BOOLEAN') }}
    {%- elif t in ['integer', 'int', 'long', 'bigint', 'short', 'smallint', 'byte', 'tinyint', 'int64'] -%}
        {{ return('INT64' if d == 'bigquery' else 'BIGINT') }}
    {%- elif t in ['double', 'float', 'real', 'float64'] -%}
        {{ return('FLOAT64' if d == 'bigquery' else 'DOUBLE') }}
    {%- elif t.startswith('decimal') or t.startswith('numeric') or t.startswith('number') or t.startswith('bignumeric') -%}
        {%- if d == 'bigquery' -%}
            {{ return('BIGNUMERIC' if t.startswith('bignumeric') else 'NUMERIC') }}
        {%- endif -%}
        {{ return(t | upper) }}
    {%- endif -%}
    {{ return(none) }}
{%- endmacro %}

{# Whether the grand-total sort leaves a Rows column out: BigQuery groups by a STRUCT or an ARRAY but can't order by
   one ("ORDER BY does not support expressions of type STRUCT<...>"). Known only from the schema: a Rows expression
   (no schema entry) is kept as a sort key. #}
{% macro pivot_unsortable(d, schema, column) -%}
    {%- if d != 'bigquery' -%}{{ return(false) }}{%- endif -%}
    {%- set t = prophecy_basics.pivot_data_type(prophecy_basics.pivot_field(schema, column)) -%}
    {{ return(t.startswith('struct') or t.startswith('record') or t.startswith('array')) }}
{%- endmacro %}

{% macro pivot_is_number(t) -%}
    {{ return(modules.re.fullmatch('-?[0-9]+([.][0-9]+)?([eE][-+]?[0-9]+)?', t) is not none) }}
{%- endmacro %}

{# A raw value as a literal of the column's kind; what isn't what the kind says is written as text. #}
{% macro pivot_literal(d, kind, raw) -%}
    {%- set t = (raw ~ '') | trim -%}
    {%- set is_bool = t | lower in ['true', 'false'] -%}
    {%- if kind == 'text' -%}
        {{ return(prophecy_basics.pivot_string(d, raw)) }}
    {%- elif kind == 'number' -%}
        {{ return(t if prophecy_basics.pivot_is_number(t) else prophecy_basics.pivot_string(d, raw)) }}
    {%- elif kind == 'boolean' -%}
        {{ return(t | upper if is_bool else prophecy_basics.pivot_string(d, raw)) }}
    {%- elif kind == 'date' -%}
        {#- Fetch values lists a date as a timestamp (2025-08-14T00:00:00Z); BigQuery rejects that in a DATE literal -#}
        {%- set day = t[:10] if (t | length > 10 and t[4:5] == '-' and t[7:8] == '-' and t[10:11] in ['T', ' ']) else t -%}
        {{ return('DATE ' ~ prophecy_basics.pivot_string(d, day)) }}
    {%- elif kind == 'datetime' and d == 'bigquery' -%}
        {{ return('DATETIME ' ~ prophecy_basics.pivot_string(d, t)) }}
    {%- elif kind in ['timestamp', 'datetime'] -%}
        {{ return('TIMESTAMP ' ~ prophecy_basics.pivot_string(d, t)) }}
    {%- elif prophecy_basics.pivot_is_number(t) -%}
        {{ return(t) }}
    {%- elif is_bool -%}
        {{ return(t | upper) }}
    {%- endif -%}
    {{ return(prophecy_basics.pivot_string(d, raw)) }}
{%- endmacro %}

{# A value read when the model runs: always a string, converted with the warehouse's safe cast, so a value that
   isn't what the schema says becomes NULL rather than SQL. #}
{% macro pivot_runtime_literal(d, kind, raw, sql_type) -%}
    {%- set text = prophecy_basics.pivot_string(d, raw) -%}
    {%- set cast = 'SAFE_CAST' if d == 'bigquery' else 'TRY_CAST' -%}
    {%- if kind in ['number', 'boolean'] and sql_type -%}
        {{ return(cast ~ '(' ~ text ~ ' AS ' ~ sql_type ~ ')') }}
    {%- elif kind == 'date' -%}
        {{ return(cast ~ '(' ~ text ~ ' AS DATE)') }}
    {%- elif kind == 'datetime' and d == 'bigquery' -%}
        {{ return(cast ~ '(' ~ text ~ ' AS DATETIME)') }}
    {%- elif kind in ['timestamp', 'datetime'] -%}
        {{ return(cast ~ '(' ~ text ~ ' AS TIMESTAMP)') }}
    {%- elif kind == 'text' -%}
        {{ return(text) }}
    {%- endif -%}
    {{ return(prophecy_basics.pivot_literal(d, 'unknown', raw)) }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- names #}

{% macro pivot_safe_name(n) -%}
    {%- set s = modules.re.sub('[^A-Za-z0-9_]+', '_', n ~ '') -%}
    {%- set s = modules.re.sub('_+', '_', s) -%}
    {%- if s.startswith('_') -%}{%- set s = s[1:] -%}{%- endif -%}
    {%- if s.endswith('_') -%}{%- set s = s[:-1] -%}{%- endif -%}
    {%- if s == '' -%}{%- set s = 'col' -%}{%- endif -%}
    {{ return('_' ~ s if s[0] in '0123456789' else s) }}
{%- endmacro %}

{#- A name the warehouse can store: each run of characters it can't store in a column name (Delta without column
    mapping, BigQuery) becomes one '_' (together with a '_' right next to it), and a '_' that only stands for such characters at the start or end is left out,
    so active_sum(amount) is active_sum_amount. A name with none of them is returned as it is. -#}
{% macro pivot_storable_name(d, n) -%}
    {%- if d == 'databricks' -%}
        {%- set bad = '[ ,;{}()\n\t=]' -%}
    {%- elif d == 'bigquery' -%}
        {%- set bad = '[!"$()*,./;?@\\[\\\\\\]^`{}~]' -%}
    {%- else -%}
        {{ return(n) }}
    {%- endif -%}
    {%- set n = n ~ '' -%}
    {%- if not modules.re.search(bad, n) -%}
        {{ return(n) }}
    {%- endif -%}
    {%- set s = modules.re.sub('_?' ~ bad ~ '+_?', '_', n) -%}
    {%- if modules.re.match(bad, n) and s | length > 1 -%}{%- set s = s[1:] -%}{%- endif -%}
    {%- if modules.re.search(bad ~ '$', n) and s | length > 1 -%}{%- set s = s[:-1] -%}{%- endif -%}
    {{ return(s) }}
{%- endmacro %}

{% macro pivot_calc_label(calculation) -%}
    {%- set labels = {
        'sum': 'Sum of', 'avg': 'Average of', 'min': 'Min of', 'max': 'Max of', 'count': 'Count of',
        'countAll': 'Count (incl. empty) of', 'distinct': 'Count distinct of',
        'distinctAll': 'Count distinct (incl. empty) of', 'pctCol': '% of column total of',
        'pctRow': '% of row total of', 'stddev': 'Standard deviation of', 'variance': 'Variance of',
        'first': 'First of', 'last': 'Last of', 'concat': 'Concatenation of', 'custom': 'Custom'} -%}
    {{ return(labels.get(calculation, calculation)) }}
{%- endmacro %}

{# "Sum of amount", or the calculation's alias. #}
{% macro pivot_calc_name(v) -%}
    {%- if v.get('alias') is not none and (v.get('alias') ~ '') | trim != '' -%}
        {{ return(v.get('alias') ~ '') }}
    {%- endif -%}
    {%- set label = prophecy_basics.pivot_calc_label(v.get('calculation')) -%}
    {%- if v.get('calculation') == 'custom' -%}
        {%- set e = prophecy_basics.pivot_txt(v.get('expression')) -%}
        {{ return(e if e != '' else label) }}
    {%- endif -%}
    {{ return((label ~ ' ' ~ prophecy_basics.pivot_unquote(prophecy_basics.pivot_txt(v.get('column')))) | trim) }}
{%- endmacro %}

{# The name the warehouse's native PIVOT gives a cell (Automatic names): labels are the combination's values as
   native PIVOT names them, aliases the values' own names. Snowflake: with native (an upgraded Pivot) the native
   names ('Q1'_SUM_AMOUNT); else the same name without the quotes, in upper case (Q1_SUM_AMOUNT). #}
{% macro pivot_automatic_name(d, labels, aliases, v, single, native=false) -%}
    {%- set calc_alias = v.get('alias') if (v.get('alias') is not none and (v.get('alias') ~ '') | trim != '') else none -%}
    {%- set col = prophecy_basics.pivot_unquote(prophecy_basics.pivot_txt(v.get('column'))) -%}
    {%- if v.get('calculation') == 'custom' -%}
        {%- set e = prophecy_basics.pivot_txt(v.get('expression')) -%}
        {%- set fn = e if e != '' else 'custom' -%}
    {%- elif v.get('calculation') == 'distinct' -%}
        {%- set fn = 'count(DISTINCT ' ~ col ~ ')' -%}
    {%- else -%}
        {%- set fn = (v.get('calculation') ~ '') | lower ~ '(' ~ col ~ ')' -%}
    {%- endif -%}
    {%- set plain = [] -%}
    {%- set written = [] -%}
    {%- for l in labels -%}
        {%- do plain.append(aliases[loop.index0] if aliases[loop.index0] is not none else l) -%}
        {%- do written.append(aliases[loop.index0] | upper if aliases[loop.index0] is not none else l) -%}
    {%- endfor -%}
    {%- set joined = plain | join('_') -%}
    {%- if d == 'snowflake' and not native -%}
        {%- set suffix = calc_alias if calc_alias is not none else (none if single else prophecy_basics.pivot_safe_name(fn)) -%}
        {{ return((joined if suffix is none else joined ~ '_' ~ suffix) | upper) }}
    {%- elif d == 'snowflake' -%}
        {%- set w = written | join('_') -%}
        {%- set suffix = calc_alias | upper if calc_alias is not none else (none if single else prophecy_basics.pivot_safe_name(fn) | upper) -%}
        {%- if suffix is none -%}
            {{ return(w) }}
        {%- elif w.startswith("'") and w.endswith("'") and w | length >= 2 -%}
            {{ return(w[:-1] ~ '_' ~ suffix ~ "'") }}
        {%- endif -%}
        {{ return(w ~ '_' ~ suffix) }}
    {%- elif d == 'bigquery' -%}
        {%- set bq = prophecy_basics.pivot_safe_name(joined) -%}
        {%- if single and calc_alias is none -%}
            {{ return(bq) }}
        {%- endif -%}
        {{ return((calc_alias if calc_alias is not none else prophecy_basics.pivot_safe_name(fn)) ~ '_' ~ bq) }}
    {%- elif d == 'duckdb' -%}
        {%- if single and calc_alias is none -%}
            {{ return(joined) }}
        {%- endif -%}
        {{ return(joined ~ '_' ~ (calc_alias if calc_alias is not none else fn)) }}
    {%- endif -%}
    {%- if single -%}
        {{ return(joined) }}
    {%- endif -%}
    {{ return(joined ~ '_' ~ (calc_alias if calc_alias is not none else fn)) }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- cells #}

{# Whole-word uses of a custom calculation's column (also qualified, in0.amount) wrapped in CASE WHEN. #}
{% macro pivot_substitute(d, expression, column, condition) -%}
    {%- set written = column | trim -%}
    {%- set ident = '[A-Za-z_][A-Za-z0-9_$]*' -%}
    {%- set plain = prophecy_basics.pivot_is_plain_column(written) -%}
    {%- if plain -%}
        {%- set last = modules.re.search('(?:`[^`]+`|"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)$', written).group(0) -%}
        {%- set own = prophecy_basics.pivot_unquote(last) -%}
    {%- else -%}
        {%- set own = written -%}
    {%- endif -%}
    {%- set c = modules.re.escape(own) -%}
    {%- set flags = '' if ('"' in written or '`' in written) else '(?i)' -%}
    {%- set dq = d not in ['databricks', 'bigquery'] -%}
    {%- set qualifier = '(?:(?:' ~ ident ~ '|`[^`]+`' ~ ('|"[^"]+"' if dq else '') ~ ')\\.)?' -%}
    {%- set bare = (c ~ '|') if ((not plain) or modules.re.fullmatch(ident, own)) else '' -%}
    {%- set name = '(?:' ~ bare ~ '`' ~ c ~ '`' ~ ('|"' ~ c ~ '"' if dq else '') ~ ')' -%}
    {%- set pattern = flags ~ '(?<![A-Za-z0-9_$`".])' ~ qualifier ~ name ~ '(?![A-Za-z0-9_$`"])' -%}
    {%- set replacement = 'CASE WHEN ' ~ (condition | replace('\\', '\\\\')) ~ ' THEN \\g<0> END' -%}
    {{ return(modules.re.sub(pattern, replacement, expression)) }}
{%- endmacro %}

{# One cell: the calculation over the input rows of one combination (condition), within the row group. #}
{% macro pivot_cell(d, v, separator, condition, any_cell, partition) -%}
    {%- set x = prophecy_basics.pivot_txt(v.get('column')) -%}
    {%- set w = 'CASE WHEN ' ~ condition ~ ' THEN ' ~ x ~ ' END' -%}
    {%- set calc = v.get('calculation') -%}
    {%- if calc in ['sum', 'avg', 'min', 'max', 'count', 'stddev', 'variance'] -%}
        {{ return((calc | upper) ~ '(' ~ w ~ ')') }}
    {%- elif calc == 'countAll' -%}
        {{ return('COUNT(CASE WHEN ' ~ condition ~ ' THEN 1 END)') }}
    {%- elif calc == 'distinct' -%}
        {{ return('COUNT(DISTINCT ' ~ w ~ ')') }}
    {%- elif calc == 'distinctAll' -%}
        {{ return('(COUNT(DISTINCT ' ~ w ~ ') + MAX(CASE WHEN ' ~ condition ~ ' AND ' ~ x ~ ' IS NULL THEN 1 ELSE 0 END))') }}
    {%- elif calc == 'concat' -%}
        {%- set sep = prophecy_basics.pivot_string(d, separator) -%}
        {%- if d == 'databricks' -%}
            {{ return('CONCAT_WS(' ~ sep ~ ', COLLECT_LIST(' ~ w ~ '))') }}
        {%- elif d == 'bigquery' -%}
            {{ return('STRING_AGG(CAST(' ~ w ~ ' AS STRING), ' ~ sep ~ ')') }}
        {%- elif d == 'snowflake' -%}
            {{ return('LISTAGG(CAST(' ~ w ~ ' AS VARCHAR), ' ~ sep ~ ')') }}
        {%- endif -%}
        {{ return('STRING_AGG(CAST(' ~ w ~ ' AS VARCHAR), ' ~ sep ~ ')') }}
    {%- elif calc in ['first', 'last'] and d == 'databricks' -%}
        {{ return((calc | upper) ~ '(' ~ w ~ ', TRUE)') }}
    {%- elif calc == 'pctCol' -%}
        {%- set s = 'SUM(' ~ w ~ ')' -%}
        {{ return(s ~ ' * 100.0 / NULLIF(SUM(' ~ s ~ ') OVER (' ~ partition ~ '), 0)') }}
    {%- elif calc == 'pctRow' -%}
        {{ return('SUM(' ~ w ~ ') * 100.0 / NULLIF(SUM(CASE WHEN ' ~ any_cell ~ ' THEN ' ~ x ~ ' END), 0)') }}
    {%- elif calc == 'custom' -%}
        {%- set e = prophecy_basics.pivot_txt(v.get('expression')) -%}
        {%- if e == '' -%}
            {{- return(prophecy_basics.gem_config_error('Pivot: write the custom calculation.')) -}}
        {%- elif x == '' -%}
            {{- return(prophecy_basics.gem_config_error('Pivot: choose the column the custom calculation uses, so it can be split by column.')) -}}
        {%- endif -%}
        {%- set split = prophecy_basics.pivot_substitute(d, e, x, condition) -%}
        {%- if split == e -%}
            {{- return(prophecy_basics.gem_config_error('Pivot: use ' ~ x ~ ' in the custom calculation, so it can be split by column.')) -}}
        {%- endif -%}
        {{ return(split) }}
    {%- endif -%}
    {{- return(prophecy_basics.gem_config_error("Pivot: the calculation '" ~ calc ~ "' isn't available for this warehouse.")) -}}
{%- endmacro %}

{% macro pivot_empty_cell(d, output, v, code, text) -%}
    {%- set mode = output.get('emptyCells') or '' -%}
    {%- if mode == 'zero' and v.get('calculation') == 'concat' -%}
        {{ return('COALESCE(NULLIF(' ~ code ~ ", ''), " ~ prophecy_basics.pivot_string(d, '0') ~ ')') }}
    {%- elif mode == 'zero' and text -%}
        {{ return('COALESCE(' ~ code ~ ', ' ~ prophecy_basics.pivot_string(d, '0') ~ ')') }}
    {%- elif mode == 'zero' -%}
        {{ return('COALESCE(' ~ code ~ ', 0)') }}
    {%- elif mode == 'value' -%}
        {%- set raw = (output.get('emptyValue') or '') ~ '' -%}
        {%- if v.get('calculation') == 'concat' -%}
            {{ return('COALESCE(NULLIF(' ~ code ~ ", ''), " ~ prophecy_basics.pivot_string(d, raw) ~ ')') }}
        {%- endif -%}
        {{ return('COALESCE(' ~ code ~ ', ' ~ prophecy_basics.pivot_literal(d, 'text' if text else 'unknown', raw) ~ ')') }}
    {%- endif -%}
    {{ return(code) }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- native PIVOT #}

{# The aggregate native PIVOT writes for a value, or none when native PIVOT can't run it. #}
{% macro pivot_native_aggregate(d, v, separator, value_code) -%}
    {%- set calc = v.get('calculation') -%}
    {%- set col = prophecy_basics.pivot_txt(v.get('column')) -%}
    {%- set simple = {'sum': 'SUM', 'avg': 'AVG', 'min': 'MIN', 'max': 'MAX', 'count': 'COUNT', 'stddev': 'STDDEV', 'variance': 'VARIANCE'} -%}
    {%- if calc in simple -%}
        {{ return(simple[calc] ~ '(' ~ value_code ~ ')') }}
    {%- elif calc in ['first', 'last'] and d == 'databricks' -%}
        {{ return((calc | upper) ~ '(' ~ value_code ~ ')') }}
    {%- elif calc == 'concat' and d == 'databricks' -%}
        {{ return('CONCAT_WS(' ~ prophecy_basics.pivot_string(d, separator) ~ ', COLLECT_LIST(' ~ value_code ~ '))') }}
    {%- elif calc == 'concat' and d in ['bigquery', 'duckdb'] -%}
        {{ return('STRING_AGG(' ~ value_code ~ ', ' ~ prophecy_basics.pivot_string(d, separator) ~ ')') }}
    {%- elif calc == 'concat' and d == 'snowflake' -%}
        {{ return('LISTAGG(' ~ value_code ~ ', ' ~ prophecy_basics.pivot_string(d, separator) ~ ')') }}
    {%- elif calc == 'distinct' and d == 'snowflake' -%}
        {{ return('COUNT(DISTINCT ' ~ value_code ~ ')') }}
    {%- elif calc == 'custom' -%}
        {%- set e = prophecy_basics.pivot_txt(v.get('expression')) -%}
        {%- if d == 'snowflake' and e != '' -%}
            {{ return(e) }}
        {%- endif -%}
        {%- set m = modules.re.fullmatch('(?s)\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*\\(\\s*(.*?)\\s*\\)\\s*', e) -%}
        {%- if m and col != '' and m.group(2) | trim == col -%}
            {{ return(m.group(1) ~ '(' ~ value_code ~ ')') }}
        {%- endif -%}
    {%- endif -%}
    {{ return(none) }}
{%- endmacro %}

{# Native PIVOT ... IN (...) when the settings are those the old Pivot gem had, else none. #}
{% macro pivot_native(d, from_sql, schema, rows, rows_all, columns, values, filters, separator, output) -%}
    {%- if filters | length > 0 or output.get('grandTotals') != false or (output.get('columnNames') or '') != ''
            or (output.get('emptyCells') or '') != '' or output.get('safeNames') == true
            or columns | length != 1 or values | length == 0 -%}
        {{ return(none) }}
    {%- endif -%}
    {%- set pc = columns[0] -%}
    {%- if (pc.get('valuesMode') or 'all') != 'fixed' or (pc.get('values') or []) | length == 0 -%}
        {{ return(none) }}
    {%- endif -%}
    {%- set pivot_code = prophecy_basics.pivot_txt(pc.get('column')) -%}
    {%- set kind = prophecy_basics.pivot_kind(schema, pivot_code) -%}
    {%- set lits = [] -%}
    {%- for pv in pc.get('values') -%}
        {%- set raw = prophecy_basics.pivot_txt(pv) -%}
        {#- dates and timestamps as the old gem wrote them: a string the warehouse compares with the column -#}
        {%- set lit = prophecy_basics.pivot_literal(d, 'text' if kind in ['date', 'timestamp', 'datetime'] else kind, raw) -%}
        {%- set a = prophecy_basics.pivot_alias(pv) -%}
        {#- native PIVOT gives an empty value's column no name (Snowflake names it ''): write it AS empty, or use the
            conditional form when another value already takes that name -#}
        {%- if raw == '' and a is none and d != 'snowflake' -%}
            {%- for other in pc.get('values') -%}
                {%- if ((prophecy_basics.pivot_alias(other) or prophecy_basics.pivot_txt(other)) ~ '') | lower == 'empty' -%}
                    {{ return(none) }}
                {%- endif -%}
            {%- endfor -%}
            {%- set a = 'empty' -%}
        {%- endif -%}
        {%- do lits.append(lit ~ (' AS ' ~ prophecy_basics.pivot_native_name(d, a) if a is not none else '')) -%}
    {%- endfor -%}

    {%- if d == 'snowflake' -%}
        {#- Snowflake's PIVOT names a column after the value with its quotes: kept only for an upgraded Pivot -#}
        {%- if not rows_all or values | length != 1 or output.get('nativeNames') != true -%}
            {{ return(none) }}
        {%- endif -%}
        {%- set v = values[0] -%}
        {%- set agg = prophecy_basics.pivot_native_aggregate(d, v, separator, prophecy_basics.pivot_txt(v.get('column'))) -%}
        {%- if agg is none or agg == '' -%}
            {{ return(none) }}
        {%- endif -%}
        {%- set a = prophecy_basics.pivot_alias(v) -%}
        {{ return('SELECT * FROM ' ~ from_sql ~ ' PIVOT(' ~ agg ~ (' AS ' ~ prophecy_basics.pivot_native_name(d, a) if a is not none else '')
            ~ ' FOR ' ~ pivot_code ~ ' IN (' ~ lits | join(', ') ~ '))') }}
    {%- endif -%}

    {%- if rows_all -%}
        {{ return(none) }}
    {%- endif -%}
    {%- set value_columns = [] -%}
    {%- for v in values -%}
        {%- set c = prophecy_basics.pivot_txt(v.get('column')) -%}
        {%- if c == '' -%}
            {{ return(none) }}
        {%- endif -%}
        {%- if c not in value_columns -%}{%- do value_columns.append(c) -%}{%- endif -%}
    {%- endfor -%}
    {%- if value_columns | length != 1 -%}
        {{ return(none) }}
    {%- endif -%}
    {%- set value_code = value_columns[0] -%}
    {%- set row_codes = [] -%}
    {%- set projections = [] -%}
    {%- for r in rows -%}
        {%- set code = prophecy_basics.pivot_txt(r) -%}
        {%- do row_codes.append(code) -%}
        {%- set a = prophecy_basics.pivot_alias(r) -%}
        {%- if a is not none and a != code and prophecy_basics.pivot_native_name(d, a) != code -%}
            {%- do projections.append(code ~ ' AS ' ~ prophecy_basics.pivot_native_name(d, a)) -%}
        {%- else -%}
            {%- do projections.append(code) -%}
        {%- endif -%}
    {%- endfor -%}
    {#- a column that is also a Row is projected again under a fixed name: one column can't have two roles in PIVOT -#}
    {%- set in_rows = pivot_code in row_codes or value_code in row_codes -%}
    {%- set pivot_ref = '__PIVOT_COL__' if in_rows else pivot_code -%}
    {%- set value_ref = '__VALUE_COL__' if in_rows else value_code -%}
    {%- set pivot_proj = pivot_code ~ ' AS __PIVOT_COL__' if in_rows else pivot_code -%}
    {%- set value_proj = value_code ~ ' AS __VALUE_COL__' if in_rows else value_code -%}
    {%- for p in [pivot_proj, value_proj] -%}
        {%- if p not in projections -%}{%- do projections.append(p) -%}{%- endif -%}
    {%- endfor -%}
    {%- set aggs = [] -%}
    {%- for v in values -%}
        {%- set agg = prophecy_basics.pivot_native_aggregate(d, v, separator, value_ref) -%}
        {%- if agg is none or agg == '' -%}
            {{ return(none) }}
        {%- endif -%}
        {%- set a = prophecy_basics.pivot_alias(v) -%}
        {%- do aggs.append(agg ~ (' AS ' ~ prophecy_basics.pivot_native_name(d, a) if a is not none else '')) -%}
    {%- endfor -%}
    {{ return('SELECT * FROM (SELECT ' ~ projections | join(', ') ~ ' FROM ' ~ from_sql ~ ') PIVOT (' ~ aggs | join(', ')
        ~ ' FOR ' ~ pivot_ref ~ ' IN (' ~ lits | join(', ') ~ '))') }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- "All values" #}

{# The distinct combinations of the "All values" fields, read when the model runs, as lists of strings. #}
{% macro pivot_read_values(d, query_from, dynamic_codes, filters_sql) -%}
    {%- if not execute -%}
        {{ return([]) }}
    {%- endif -%}
    {%- set text_type = prophecy_basics.pivot_text_type(d) -%}
    {%- set inner = [] -%}
    {%- set outer = [] -%}
    {%- set conds = [] -%}
    {%- set order = [] -%}
    {%- for c in dynamic_codes -%}
        {%- do inner.append(prophecy_basics.pivot_target(c) ~ ' AS pivot_v' ~ loop.index0) -%}
        {#- a marker keeps dbt's result table from reading '01' as the number 1 -#}
        {%- do outer.append("CONCAT('~', CAST(pivot_v" ~ loop.index0 ~ ' AS ' ~ text_type ~ ')) AS pivot_s' ~ loop.index0) -%}
        {%- do conds.append(prophecy_basics.pivot_target(c) ~ ' IS NOT NULL') -%}
        {%- do order.append('pivot_v' ~ loop.index0) -%}
    {%- endfor -%}
    {%- set sql = 'SELECT ' ~ outer | join(', ') ~ ' FROM (SELECT DISTINCT ' ~ inner | join(', ') ~ ' FROM ' ~ query_from
        ~ ' WHERE ' ~ (conds + filters_sql) | join(' AND ') ~ ') AS pivot_values ORDER BY ' ~ order | join(', ') -%}
    {%- set result = run_query(sql) -%}
    {%- set found = [] -%}
    {%- for r in result.rows -%}
        {%- set one = [] -%}
        {%- for i in range(dynamic_codes | length) -%}
            {%- do one.append((r[i] ~ '')[1:]) -%}
        {%- endfor -%}
        {%- do found.append(one) -%}
    {%- endfor -%}
    {{ return(found) }}
{%- endmacro %}


{# ------------------------------------------------------------------------------------------- the query #}

{% macro pivot_render(d, relation_name, schema, rows, columns, values, filters, separator, output, input_relations) -%}
    {%- set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] -%}
    {%- set from_sql = relation_list | join(', ') -%}
    {%- if schema is string -%}
        {%- set schema = fromjson(schema) if schema | trim != '' else [] -%}
    {%- endif -%}
    {%- set rows = rows or [] -%}
    {%- set columns = columns or [] -%}
    {%- set values = values or [] -%}
    {%- set filters = filters or [] -%}
    {%- set output = output or {} -%}
    {%- set separator = separator if separator is not none else ', ' -%}
    {#- one entry per input port: the split input as a relation (ref / source), or none when it isn't split -#}
    {%- set input_relations = input_relations if (input_relations is iterable and input_relations is not string) else [] -%}
    {%- set input_relation = input_relations[0] if (input_relations | length > 0 and input_relations[0] is not none and (input_relations[0] ~ '') | trim != '') else none -%}
    {%- if columns | length == 0 -%}
        {{- return(prophecy_basics.gem_config_error('Pivot: add at least one Columns field.')) -}}
    {%- endif -%}
    {%- if values | length == 0 -%}
        {{- return(prophecy_basics.gem_config_error('Pivot: add at least one value.')) -}}
    {%- endif -%}
    {%- set rows_all = rows | length == 1 and prophecy_basics.pivot_txt(rows[0]) == '*' -%}
    {#- an upgraded Pivot keeps the names the old native gem gave (Snowflake: with the values' quotes) -#}
    {%- set native_names = output.get('nativeNames') == true -%}

    {#- native PIVOT for the settings the old Pivot gem had: same SQL, same column names -#}
    {%- set native = prophecy_basics.pivot_native(d, from_sql, schema, rows, rows_all, columns, values, filters, separator, output) -%}
    {%- if native is not none and native != '' -%}
        {{ return(native) }}
    {%- endif -%}

    {#- Rows: as written, or every input column not pivoted or calculated for * -#}
    {%- set row_items = [] -%}
    {%- if rows_all -%}
        {%- if schema | length == 0 -%}
            {{- return(prophecy_basics.gem_config_error('Pivot: all columns in Rows needs the input columns (schema).')) -}}
        {%- endif -%}
        {%- set used = [] -%}
        {%- for c in columns -%}
            {%- set f = prophecy_basics.pivot_field(schema, prophecy_basics.pivot_txt(c.get('column'))) -%}
            {%- if f is not none -%}{%- do used.append((f.get('name') ~ '') | lower) -%}{%- endif -%}
        {%- endfor -%}
        {%- for v in values -%}
            {%- set f = prophecy_basics.pivot_field(schema, prophecy_basics.pivot_txt(v.get('column'))) -%}
            {%- if f is not none -%}{%- do used.append((f.get('name') ~ '') | lower) -%}{%- endif -%}
        {%- endfor -%}
        {%- for f in schema -%}
            {%- set n = f.get('name') ~ '' -%}
            {%- if n | lower not in used -%}
                {%- do row_items.append({'code': prophecy_basics.pivot_name(d, n), 'name': n}) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- else -%}
        {%- for r in rows -%}
            {%- set code = prophecy_basics.pivot_txt(r) -%}
            {%- set a = prophecy_basics.pivot_alias(r) -%}
            {%- set n = a if a is not none else (prophecy_basics.pivot_unquote(code) if prophecy_basics.pivot_is_plain_column(code) else none) -%}
            {%- do row_items.append({'code': code, 'name': n}) -%}
        {%- endfor -%}
    {%- endif -%}
    {#- BigQuery resolves GROUP BY names to SELECT aliases first: qualify plain Rows columns with the input -#}
    {%- if d == 'bigquery' and relation_list | length == 1 and prophecy_basics.pivot_is_plain_column(from_sql) and '.' not in from_sql -%}
        {%- for r in row_items -%}
            {%- if prophecy_basics.pivot_is_plain_column(r.code) and '.' not in r.code -%}
                {%- do r.update({'name': r.name if r.name is not none else prophecy_basics.pivot_unquote(r.code), 'code': from_sql ~ '.' ~ r.code}) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}

    {#- filters, written as literals of each column's type -#}
    {%- set filters_sql = [] -%}
    {%- for f in filters -%}
        {%- set column = prophecy_basics.pivot_txt(f.get('column')) -%}
        {%- set kind = prophecy_basics.pivot_kind(schema, column) -%}
        {%- set lits = [] -%}
        {%- for raw in (f.get('values') or []) -%}
            {%- do lits.append(prophecy_basics.pivot_literal(d, kind, raw)) -%}
        {%- endfor -%}
        {%- do filters_sql.append(prophecy_basics.pivot_target(column) ~ ' IN (' ~ lits | join(', ') ~ ')') -%}
    {%- endfor -%}

    {#- the values of each Columns field: fixed, or read when the model runs ("All values" fields loop outermost) -#}
    {%- set dynamic = [] -%}
    {%- for c in columns -%}
        {%- if (c.get('valuesMode') or 'all') != 'fixed' -%}{%- do dynamic.append(loop.index0) -%}{%- endif -%}
    {%- endfor -%}
    {%- set order = dynamic + (range(columns | length) | reject('in', dynamic) | list) -%}
    {%- set codes = [] -%}
    {%- set kinds = [] -%}
    {%- for i in range(columns | length) -%}
        {%- set code = prophecy_basics.pivot_txt(columns[i].get('column')) -%}
        {%- do codes.append(code) -%}
        {%- do kinds.append(prophecy_basics.pivot_kind(schema, code)) -%}
    {%- endfor -%}

    {#- a combination: per field in `order`, {'raw', 'alias', 'lit', 'label'} -#}
    {%- set ns = namespace(combos=[[]]) -%}
    {%- if dynamic | length > 0 -%}
        {%- set dynamic_codes = [] -%}
        {%- for i in dynamic -%}{%- do dynamic_codes.append(codes[i]) -%}{%- endfor -%}
        {%- set query_from = (input_relation ~ ' AS ' ~ (relation_list[0] if prophecy_basics.pivot_is_plain_column(relation_list[0]) and '.' not in relation_list[0] else 'in0'))
            if input_relation is not none else from_sql -%}
        {%- set found = prophecy_basics.pivot_read_values(d, query_from, dynamic_codes, filters_sql) -%}
        {%- if found | length == 0 -%}
            {%- set found = [] -%}
            {%- set none_row = [] -%}
            {%- for i in dynamic -%}{%- do none_row.append('no_values') -%}{%- endfor -%}
            {%- do found.append(none_row) -%}
        {%- endif -%}
        {%- set ns.combos = [] -%}
        {%- for r in found -%}
            {%- set one = [] -%}
            {%- for i in dynamic -%}
                {%- set raw = r[loop.index0] -%}
                {%- set kind = kinds[i] -%}
                {%- set lit = prophecy_basics.pivot_runtime_literal(d, kind, raw, prophecy_basics.pivot_sql_type(d, schema, codes[i])) -%}
                {%- if d == 'snowflake' and native_names -%}
                    {%- set label = raw if (kind in ['number', 'boolean'] or (kind == 'unknown' and lit == raw)) else "'" ~ raw ~ "'" -%}
                {%- else -%}
                    {%- set label = raw -%}
                {%- endif -%}
                {%- do one.append({'raw': raw, 'alias': none, 'lit': lit, 'label': label}) -%}
            {%- endfor -%}
            {%- do ns.combos.append(one) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- for i in order[dynamic | length:] -%}
        {%- set pc = columns[i] -%}
        {%- if (pc.get('values') or []) | length == 0 -%}
            {{- return(prophecy_basics.gem_config_error('Pivot: add at least one value to ' ~ codes[i] ~ ', or use all values.')) -}}
        {%- endif -%}
        {%- set expanded = [] -%}
        {%- for combo in ns.combos -%}
            {%- for pv in pc.get('values') -%}
                {%- set raw = prophecy_basics.pivot_txt(pv) -%}
                {%- set lit = prophecy_basics.pivot_literal(d, kinds[i], raw) -%}
                {%- if d == 'snowflake' and native_names and kinds[i] == 'date' -%}
                    {%- set label = "TO_DATE('" ~ raw ~ "')" -%}
                {%- elif d == 'snowflake' and native_names -%}
                    {%- set label = lit -%}
                {%- elif d == 'snowflake' and kinds[i] == 'date' -%}
                    {#- the day, as the condition compares it (Fetch values lists a date as 2025-08-14T00:00:00Z) -#}
                    {%- set t = raw | trim -%}
                    {%- set label = t[:10] if (t | length > 10 and t[4:5] == '-' and t[7:8] == '-' and t[10:11] in ['T', ' ']) else raw -%}
                {%- else -%}
                    {%- set label = raw -%}
                {%- endif -%}
                {%- do expanded.append(combo + [{'raw': raw, 'alias': prophecy_basics.pivot_alias(pv), 'lit': lit, 'label': label}]) -%}
            {%- endfor -%}
        {%- endfor -%}
        {%- set ns.combos = expanded -%}
    {%- endfor -%}
    {%- set combos = ns.combos -%}

    {#- conditions per combination, and the condition of every shown cell (row totals) -#}
    {%- set conditions = [] -%}
    {%- for combo in combos -%}
        {%- set parts = [] -%}
        {%- for item in combo -%}
            {%- do parts.append(prophecy_basics.pivot_target(codes[order[loop.index0]]) ~ ' = ' ~ item.lit) -%}
        {%- endfor -%}
        {%- do conditions.append(parts | join(' AND ')) -%}
    {%- endfor -%}
    {%- if dynamic | length == 0 -%}
        {%- if conditions | length == 1 -%}
            {%- set any_cell = conditions[0] -%}
        {%- else -%}
            {%- set wrapped = [] -%}
            {%- for c in conditions -%}{%- do wrapped.append('(' ~ c ~ ')') -%}{%- endfor -%}
            {%- set any_cell = '(' ~ wrapped | join(' OR ') ~ ')' -%}
        {%- endif -%}
    {%- else -%}
        {%- set parts = [] -%}
        {%- for i in order -%}
            {%- if i in dynamic -%}
                {%- do parts.append(prophecy_basics.pivot_target(codes[i]) ~ ' IS NOT NULL') -%}
            {%- else -%}
                {%- set lits = [] -%}
                {%- for pv in columns[i].get('values') -%}
                    {%- do lits.append(prophecy_basics.pivot_literal(d, kinds[i], prophecy_basics.pivot_txt(pv))) -%}
                {%- endfor -%}
                {%- do parts.append(prophecy_basics.pivot_target(codes[i]) ~ ' IN (' ~ lits | join(', ') ~ ')') -%}
            {%- endif -%}
        {%- endfor -%}
        {%- set any_cell = parts | join(' AND ') -%}
    {%- endif -%}

    {%- set totals = (output.get('grandTotals') if output.get('grandTotals') is not none else not rows_all) and row_items | length > 0 -%}
    {%- set partition = 'PARTITION BY GROUPING(' ~ row_items[0].code ~ ')' if totals else '' -%}

    {#- names, in the order of the Columns fields in the dialog -#}
    {%- set single = values | length == 1 -%}
    {%- set name_sep = output.get('nameSeparator') if output.get('nameSeparator') is not none else ' - ' -%}
    {%- set column_names = output.get('columnNames') or '' -%}
    {%- set seen = [] -%}
    {%- for r in row_items -%}{%- if r.name is not none -%}{%- do seen.append(r.name | lower) -%}{%- endif -%}{%- endfor -%}
    {%- set named = [] -%}
    {%- for combo in combos -%}
        {%- set by_field = {} -%}
        {%- for item in combo -%}{%- do by_field.update({order[loop.index0]: item}) -%}{%- endfor -%}
        {%- set ordered = [] -%}
        {%- for i in range(columns | length) -%}{%- do ordered.append(by_field[i]) -%}{%- endfor -%}
        {%- set value_names = [] -%}
        {%- set labels = [] -%}
        {%- set aliases = [] -%}
        {%- set blank = namespace(any=false) -%}
        {%- for item in ordered -%}
            {#- an empty value ('') has no name of its own: its part of the column name is empty -#}
            {%- if item.alias is none and item.raw == '' -%}{%- set blank.any = true -%}{%- endif -%}
            {%- do value_names.append(item.alias if item.alias is not none else (item.raw if item.raw != '' else 'empty')) -%}
            {%- do labels.append(item.label if item.label != '' else 'empty') -%}
            {%- do aliases.append(item.alias) -%}
        {%- endfor -%}
        {%- set condition = conditions[loop.index0] -%}
        {%- for v in values -%}
            {%- if column_names == 'calc_value' -%}
                {%- set name = ([prophecy_basics.pivot_calc_name(v)] + value_names) | join(name_sep) -%}
            {%- elif column_names != '' -%}
                {%- set name = (value_names + [prophecy_basics.pivot_calc_name(v)]) | join(name_sep) -%}
            {%- else -%}
                {%- set name = prophecy_basics.pivot_automatic_name(d, labels, aliases, v, single, native_names) -%}
            {%- endif -%}
            {%- set name = prophecy_basics.pivot_safe_name(name) if output.get('safeNames') == true else prophecy_basics.pivot_storable_name(d, name) -%}
            {%- do named.append({'name': name, 'blank': blank.any, 'v': v, 'condition': condition}) -%}
        {%- endfor -%}
    {%- endfor -%}

    {#- unique names, in order; a name made with the empty placeholder yields to the names of real values, so a
        value that is really "empty" keeps its name and the '' column becomes empty_2 -#}
    {%- for blank_pass in [false, true] -%}
        {%- for cell in named -%}
            {%- if cell.blank == blank_pass -%}
                {%- set unique = namespace(name=cell.name, n=2) -%}
                {%- for _ in range(1000) -%}
                    {%- if unique.name | lower in seen -%}
                        {%- set unique.name = cell.name ~ '_' ~ unique.n -%}
                        {%- set unique.n = unique.n + 1 -%}
                    {%- endif -%}
                {%- endfor -%}
                {%- do seen.append(unique.name | lower) -%}
                {%- do cell.update({'unique': unique.name}) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}

    {%- set cells = [] -%}
    {%- for cell in named -%}
        {%- set v = cell.v -%}
        {%- set code = prophecy_basics.pivot_cell(d, v, separator, cell.condition, any_cell, partition) -%}
        {%- set text = v.get('calculation') in ['min', 'max', 'first', 'last']
            and prophecy_basics.pivot_kind(schema, prophecy_basics.pivot_txt(v.get('column'))) == 'text' -%}
        {%- if d == 'snowflake' and column_names == '' and not native_names -%}
            {%- set written = prophecy_basics.pivot_snowflake_cell_name(cell.unique) -%}
        {%- else -%}
            {%- set written = prophecy_basics.pivot_quote(d, cell.unique) -%}
        {%- endif -%}
        {%- do cells.append(prophecy_basics.pivot_empty_cell(d, output, v, code, text) ~ ' AS ' ~ written) -%}
    {%- endfor -%}

    {%- set projection = [] -%}
    {%- for r in row_items -%}
        {%- if loop.first and totals -%}
            {%- set name = r.name if r.name is not none else prophecy_basics.pivot_safe_name(r.code) -%}
            {%- set last = modules.re.search('(?:`[^`]+`|"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)$', r.code) -%}
            {%- set written = last.group(0) if (prophecy_basics.pivot_is_plain_column(r.code) and last and prophecy_basics.pivot_unquote(last.group(0)) == name) else prophecy_basics.pivot_name(d, name) -%}
            {#- BigQuery matches a grouped expression only as a whole SELECT item, not inside the CASE ("neither
                grouped nor aggregated"): read a Rows expression's group value with ANY_VALUE, the same for every
                input row of the group -#}
            {%- set value = ('ANY_VALUE(' ~ r.code ~ ')') if (d == 'bigquery' and not prophecy_basics.pivot_is_plain_column(r.code)) else r.code -%}
            {%- do projection.append('CASE WHEN GROUPING(' ~ r.code ~ ') = 1 THEN ' ~ prophecy_basics.pivot_string(d, 'Grand total')
                ~ ' ELSE CAST(' ~ value ~ ' AS ' ~ prophecy_basics.pivot_text_type(d) ~ ') END AS ' ~ written) -%}
        {%- elif r.name is not none and prophecy_basics.pivot_unquote(r.code.split('.')[-1]) != r.name -%}
            {%- do projection.append(r.code ~ ' AS ' ~ prophecy_basics.pivot_name(d, r.name)) -%}
        {%- else -%}
            {%- do projection.append(r.code) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- set row_codes = [] -%}
    {%- for r in row_items -%}{%- do row_codes.append(r.code) -%}{%- endfor -%}
    {%- set sql = 'SELECT ' ~ (projection + cells) | join(', ') ~ ' FROM ' ~ from_sql -%}
    {%- if filters_sql | length > 0 -%}
        {%- set sql = sql ~ ' WHERE ' ~ filters_sql | join(' AND ') -%}
    {%- endif -%}
    {%- if row_codes | length > 0 and totals -%}
        {#- Grand total last, the groups ascending by the Rows values (as grouped, so numbers sort as numbers): the
            grouped query also selects hidden sort columns (the GROUPING flag, then each Rows value), and an outer
            query orders by them and drops them, so the output columns, their names, order and types don't change.
            Sorting in the grouped query itself can't work for every Rows field: there a name resolves to the
            output column of the same name (the first one holds the 'Grand total' text), and Databricks and
            BigQuery can't take a Rows expression in its ORDER BY. -#}
        {%- set taken = [] -%}
        {%- for n in seen -%}{%- do taken.append(n | lower) -%}{%- endfor -%}
        {%- for f in schema -%}{%- do taken.append((f.get('name') ~ '') | lower) -%}{%- endfor -%}
        {%- set prefix = namespace(value='prophecy_pivot_') -%}
        {%- for _ in range(100) -%}
            {%- set clash = namespace(any=false) -%}
            {%- for t in taken -%}{%- if t.startswith(prefix.value) -%}{%- set clash.any = true -%}{%- endif -%}{%- endfor -%}
            {%- if clash.any -%}{%- set prefix.value = prefix.value ~ 'x_' -%}{%- endif -%}
        {%- endfor -%}
        {%- set hidden = [prefix.value ~ 'total'] -%}
        {%- set keys = ['GROUPING(' ~ row_codes[0] ~ ') AS ' ~ prefix.value ~ 'total'] -%}
        {%- for c in row_codes -%}
            {#- on BigQuery a STRUCT or ARRAY Rows column is grouped but not sorted (see pivot_unsortable) -#}
            {%- if not prophecy_basics.pivot_unsortable(d, schema, c) -%}
                {%- do hidden.append(prefix.value ~ 'row_' ~ loop.index) -%}
                {%- do keys.append(c ~ ' AS ' ~ prefix.value ~ 'row_' ~ loop.index) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- set sql = 'SELECT ' ~ (projection + cells + keys) | join(', ') ~ ' FROM ' ~ from_sql -%}
        {%- if filters_sql | length > 0 -%}
            {%- set sql = sql ~ ' WHERE ' ~ filters_sql | join(' AND ') -%}
        {%- endif -%}
        {%- set sql = sql ~ ' GROUP BY GROUPING SETS ((' ~ row_codes | join(', ') ~ '), ())' -%}
        {%- set order_by = [] -%}
        {%- for h in hidden -%}{%- do order_by.append(h ~ ' ASC NULLS LAST') -%}{%- endfor -%}
        {%- set sql = 'SELECT *' ~ (' EXCLUDE (' if d in ['snowflake', 'duckdb'] else ' EXCEPT (') ~ hidden | join(', ')
            ~ ') FROM (' ~ sql ~ ') AS pivot_grouped ORDER BY ' ~ order_by | join(', ') -%}
    {%- elif row_codes | length > 0 -%}
        {%- set sql = sql ~ ' GROUP BY ' ~ row_codes | join(', ') -%}
    {%- endif -%}
    {{ return(sql) }}
{%- endmacro %}
