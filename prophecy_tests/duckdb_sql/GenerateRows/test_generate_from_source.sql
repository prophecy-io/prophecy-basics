-- Test: GenerateRows macro - expanding every source row into a sequence (DuckDB)
-- Each case embeds the macro in a CTE, the way Prophecy-generated models call it, then
-- compares the output column list and the ordered values (as text) with the expected result.
--
--   orders:        one row per ordered unit; an order with qty 0 produces no rows
--   subscriptions: weekly billing dates from start_date through end_date (inclusive)
--   loans:         repayment schedule; the generated balance replaces the source balance
--                  column, while payload.balance still reads the source value
--   spaced name:   the generated column "my col" replaces the source column "my col"
--   _iter column:  a source column named _iter does not clash with the step counter and
--                  stays in the output
--   payload text:  "payload." inside a string literal of the condition is left alone
--   bare column:   an input column referenced without the payload. prefix

{% if execute %}
{% set cases = [] %}

{% set macro_query %}
WITH orders AS (
    SELECT 101 AS order_id, 3 AS qty
    UNION ALL SELECT 102, 1
    UNION ALL SELECT 103, 0
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['orders'],
        '[{"name": "order_id", "dataType": "integer"}, {"name": "qty", "dataType": "integer"}]',
        '1',
        'unit_no <= payload.qty',
        'unit_no + 1',
        'unit_no',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY order_id, unit_no
{% endset %}
{% do cases.append({"name": "one row per ordered unit", "columns": ["order_id", "qty", "unit_no"], "expect": {"order_id": ["101", "101", "101", "102"], "unit_no": ["1", "2", "3", "1"]}, "sql": macro_query}) %}

{% set macro_query %}
WITH subscriptions AS (
    SELECT 1 AS sub_id, DATE '2024-01-01' AS start_date, DATE '2024-01-29' AS end_date
    UNION ALL SELECT 2, DATE '2024-02-10', DATE '2024-02-20'
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['subscriptions'],
        '[{"name": "sub_id", "dataType": "integer"}, {"name": "start_date", "dataType": "date"}, {"name": "end_date", "dataType": "date"}]',
        'payload.start_date',
        'billing_date <= payload.end_date',
        'billing_date + 7',
        'billing_date',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY sub_id, billing_date
{% endset %}
{% do cases.append({"name": "weekly billing dates through end_date", "columns": ["sub_id", "start_date", "end_date", "billing_date"], "expect": {"sub_id": ["1", "1", "1", "1", "1", "2", "2"], "billing_date": ["2024-01-01", "2024-01-08", "2024-01-15", "2024-01-22", "2024-01-29", "2024-02-10", "2024-02-17"]}, "sql": macro_query}) %}

{% set macro_query %}
WITH loans AS (
    SELECT 1 AS loan_id, 1000 AS balance, 300 AS monthly_payment
    UNION ALL SELECT 2, 500, 500
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['loans'],
        '[{"name": "loan_id", "dataType": "integer"}, {"name": "balance", "dataType": "integer"}, {"name": "monthly_payment", "dataType": "integer"}]',
        'payload.balance',
        'balance > 0',
        'balance - payload.monthly_payment',
        'balance',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY loan_id, balance DESC
{% endset %}
{% do cases.append({"name": "repayment schedule replaces the source balance column", "columns": ["loan_id", "monthly_payment", "balance"], "expect": {"loan_id": ["1", "1", "1", "1", "2"], "balance": ["1000", "700", "400", "100", "500"]}, "sql": macro_query}) %}

{% set macro_query %}
WITH items AS (
    SELECT 1 AS id, 10 AS "my col"
    UNION ALL SELECT 2, 20
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['items'],
        '[{"name": "id", "dataType": "integer"}, {"name": "my col", "dataType": "integer"}]',
        'payload."my col"',
        '"my col" < 40',
        '"my col" + 10',
        'my col',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY id, "my col"
{% endset %}
{% do cases.append({"name": "generated column with a space replaces the source column", "columns": ["id", "my col"], "expect": {"id": ["1", "1", "1", "2", "2"], "my col": ["10", "20", "30", "20", "30"]}, "sql": macro_query}) %}

{% set macro_query %}
WITH events AS (
    SELECT 1 AS id, 7 AS _iter
    UNION ALL SELECT 2, 8
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['events'],
        '[{"name": "id", "dataType": "integer"}, {"name": "_iter", "dataType": "integer"}]',
        '1',
        'step <= 2',
        'step + 1',
        'step',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY id, step
{% endset %}
{% do cases.append({"name": "source column named _iter is kept", "columns": ["id", "_iter", "step"], "expect": {"id": ["1", "1", "2", "2"], "_iter": ["7", "7", "8", "8"], "step": ["1", "2", "1", "2"]}, "sql": macro_query}) %}

{% set macro_query %}
WITH notes AS (
    SELECT 1 AS id, 'see payload.x' AS note
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['notes'],
        '[{"name": "id", "dataType": "integer"}, {"name": "note", "dataType": "string"}]',
        '1',
        'n <= 2 and payload.note = \'see payload.x\'',
        'n + 1',
        'n',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY n
{% endset %}
{% do cases.append({"name": "payload. inside a string literal is not rewritten", "columns": ["id", "note", "n"], "expect": {"n": ["1", "2"]}, "sql": macro_query}) %}

{% set macro_query %}
WITH orders AS (
    SELECT 101 AS order_id, 2 AS qty
    UNION ALL SELECT 102, 1
),
generated AS (
    {{ prophecy_basics.GenerateRows(
        ['orders'],
        '[{"name": "order_id", "dataType": "integer"}, {"name": "qty", "dataType": "integer"}]',
        '1',
        'unit_no <= qty',
        'unit_no + 1',
        'unit_no',
        '100',
        'recursive'
    ) }}
)
SELECT * FROM generated ORDER BY order_id, unit_no
{% endset %}
{% do cases.append({"name": "input column referenced without the payload prefix", "columns": ["order_id", "qty", "unit_no"], "expect": {"order_id": ["101", "101", "102"], "unit_no": ["1", "2", "1"]}, "sql": macro_query}) %}

{% for case in cases %}
    {% set results = run_query(case.sql) %}
    {% if (results.column_names | list) != case.columns %}
        {{ exceptions.raise_compiler_error("GenerateRows test '" ~ case.name ~ "' FAILED: expected columns " ~ case.columns ~ ", got " ~ (results.column_names | list)) }}
    {% endif %}
    {% for col, expected in case.expect.items() %}
        {% set actual = results.columns[col].values() | map('string') | list %}
        {% if actual != expected %}
            {{ exceptions.raise_compiler_error("GenerateRows test '" ~ case.name ~ "' FAILED on column " ~ col ~ ": expected " ~ expected ~ ", got " ~ actual) }}
        {% endif %}
    {% endfor %}
{% endfor %}

{% endif %}

SELECT 1 WHERE 1=0
