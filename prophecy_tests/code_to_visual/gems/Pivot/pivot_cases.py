"""Shared fixtures of the Pivot tests: a small sales table per warehouse, old (v1, native) Pivot gems with the SQL
the native gem wrote for them (DbPivot / BQPivot / DuckDBPivot / SFPivot .apply on sud-altryx-parity-gems), and
new-gem settings per macro form. The DuckDB tests run them here; the same cases run on the QA warehouses by hand.
"""

DIALECT_OF_COMPONENT = {"DbPivot": "databricks", "BQPivot": "bigquery", "Pivot": "snowflake", "DuckDBPivot": "duckdb"}
PROVIDER_OF_DIALECT = {"databricks": "Databricks", "bigquery": "BigQuery", "snowflake": "Snowflake",
                       "duckdb": "ProphecyManaged"}

COLUMNS = ["region", "quarter", "product", "year", "amount"]
SALES = [
    ("East", "Q1", "a", 2023, 10),
    ("East", "Q2", "b", 2023, 20),
    ("East", "Q1", "b", 2024, 5),
    ("West", "Q1", "a", 2024, 7),
    ("West", "Q2", "O'x", 2024, 3),
    ("West", "Q3", "c\\d", 2023, 1),
    ("North", "Q'4", "a", 2024, 4),
    ("North", 'say "hi"', "b", 2023, 6),
    ("North", "Q1", "b", 2023, None),
    ("South", "Q\\6", "a", 2023, 8),
]


def string_literal(dialect, raw):
    if dialect == "databricks":
        return "'" + raw.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if dialect == "bigquery":
        return "'" + raw.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n") + "'"
    if dialect == "snowflake":
        return "'" + raw.replace("\\", "\\\\").replace("'", "''") + "'"
    return "'" + raw.replace("'", "''") + "'"


def int_type(dialect):
    return {"bigquery": "INT64", "databricks": "INT"}.get(dialect, "INTEGER")


def sales_sql(dialect):
    """The sales rows as a query (UNION ALL of literals, which every warehouse reads)."""
    selects = []
    for row in SALES:
        cells = []
        for name, value in zip(COLUMNS, row):
            if value is None:
                sql = f"CAST(NULL AS {int_type(dialect)})"
            elif isinstance(value, int):
                sql = f"CAST({value} AS {int_type(dialect)})"
            else:
                sql = string_literal(dialect, value)
            cells.append(f"{sql} AS {name}")
        selects.append("SELECT " + ", ".join(cells))
    return " UNION ALL ".join(selects)


def schema(dialect):
    """The input port's columns, as onChange stores them (Snowflake reports unquoted names in upper case)."""
    types = {"region": "String", "quarter": "String", "product": "String", "year": "Integer", "amount": "Integer"}
    return [{"name": n.upper() if dialect == "snowflake" else n, "dataType": types[n]} for n in COLUMNS]


def port_schema(dialect):
    return {"fields": [{"name": f["name"], "dataType": {"type": f["dataType"]}} for f in schema(dialect)]}


def case_schema(case, dialect):
    """The input columns a case's upgrade sees: its own (name, type) list, else the sales table's."""
    if "schema" not in case:
        return schema(dialect)
    return [{"name": n, "dataType": t} for n, t in case["schema"]]


def case_port_schema(case, dialect):
    return {"fields": [{"name": f["name"], "dataType": {"type": f["dataType"]}} for f in case_schema(case, dialect)]}


def case_input(case, table):
    """The case's input over the sales table: its own select list (names that need quoting), else every column."""
    return f"SELECT {case.get('input', '*')} FROM {table}"


def e(text, alias=None):
    """An expression as native gems store it."""
    return {"expression": {"expression": text, "_row_id": None}, "alias": alias, "description": None,
            "_row_id": None}


# ------------------------------------------------------------------------------------------------- old gems
# Each: component, v1 properties as stored, the SQL v1 generated for them ({in0} = its input), and the output columns.

V1_CASES = [
    dict(id="db_sum_value_alias", component="DbPivot",
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1"), e("'Q2'", "second")], "groupAliases": [e("region")],
             "isPivotColumnString": True, "separator": e("', '"), "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, amount FROM {in0}) PIVOT (SUM(amount) FOR quarter IN ('Q1', 'Q2' AS second))"),
    dict(id="db_two_functions_aliases", component="DbPivot",
         v1={"aggregateFunctions": [e("SUM", "total"), e("AVG")], "valueColumn": e("amount"),
             "pivotColumn": e("quarter"), "pivotColumnValues": [e("Q1"), e("Q2")], "groupAliases": [e("region")],
             "isPivotColumnString": True, "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, amount FROM {in0}) PIVOT (SUM(amount) AS total, AVG(amount) FOR quarter IN ('Q1', 'Q2'))"),
    dict(id="db_concat_ws", component="DbPivot",
         v1={"aggregateFunctions": [e("CONCAT_WS")], "valueColumn": e("product"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1"), e("Q2")], "groupAliases": [e("region")], "separator": e("'|'"),
             "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, product FROM {in0}) PIVOT (CONCAT_WS('|', COLLECT_LIST(product)) FOR quarter IN ('Q1', 'Q2'))"),
    dict(id="db_pivot_column_in_rows", component="DbPivot",
         v1={"aggregateFunctions": [e("MAX")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1"), e("Q2")], "groupAliases": [e("region"), e("quarter")],
             "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, quarter AS __PIVOT_COL__, amount AS __VALUE_COL__ FROM {in0}) PIVOT (MAX(__VALUE_COL__) FOR __PIVOT_COL__ IN ('Q1', 'Q2'))"),
    dict(id="db_legacy_column_groups", component="DbPivot",
         v1={"aggregateFunctions": [e("COUNT")], "valueColumn": e("amount"), "pivotColumn": e("year"),
             "pivotColumnValues": [e("2023"), e("2024")], "columnGroups": ["region"], "groupAliases": [],
             "isPivotColumnString": False, "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, year, amount FROM {in0}) PIVOT (COUNT(amount) FOR year IN (2023, 2024))"),
    dict(id="bq_sum_value_alias", component="BQPivot",
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1"), e("'Q2'", "second")], "groupAliases": [e("region")],
             "isPivotColumnString": True, "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, amount FROM {in0}) PIVOT (SUM(amount) FOR quarter IN ('Q1', 'Q2' AS second))"),
    dict(id="bq_string_agg", component="BQPivot",
         v1={"aggregateFunctions": [e("STRING_AGG", "names")], "valueColumn": e("product"),
             "pivotColumn": e("quarter"), "pivotColumnValues": [e("Q1"), e("Q2")], "groupAliases": [e("region")],
             "separator": e("'|'"), "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, product FROM {in0}) PIVOT (STRING_AGG(product, '|') AS names FOR quarter IN ('Q1', 'Q2'))"),
    dict(id="bq_number_values", component="BQPivot",
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("year"),
             "pivotColumnValues": [e("2023"), e("2024")], "groupAliases": [e("region")],
             "isPivotColumnString": False, "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, year, amount FROM {in0}) PIVOT (SUM(amount) FOR year IN (2023, 2024))"),
    dict(id="duck_string_flag_drops_alias", component="DuckDBPivot",
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1"), e("Q2", "second")], "groupAliases": [e("region")],
             "isPivotColumnString": True, "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, amount FROM {in0}) PIVOT (SUM(amount) FOR quarter IN ('Q1', 'Q2'))"),
    dict(id="duck_quoted_values_string_agg", component="DuckDBPivot",
         v1={"aggregateFunctions": [e("STRING_AGG")], "valueColumn": e("product"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q1'"), e("'Q''4'", "q4")], "groupAliases": [e("region")],
             "separator": e("'; '"), "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, quarter, product FROM {in0}) PIVOT (STRING_AGG(product, '; ') FOR quarter IN ('Q1', 'Q''4' AS q4))"),
    dict(id="sf_sum", component="Pivot",
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q1'"), e("'Q2'")], "expressions": [], "inputAlias": "in0"},
         sql="SELECT * FROM {in0} PIVOT(SUM(amount) FOR quarter IN ('Q1', 'Q2'))"),
    dict(id="sf_alias_and_quote", component="Pivot",
         v1={"aggregateExpression": e("MAX(amount)", "top"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q1'"), e("'Q''4'")], "expressions": [], "inputAlias": "in0"},
         sql="SELECT * FROM {in0} PIVOT(MAX(amount) AS top FOR quarter IN ('Q1', 'Q''4'))"),
    dict(id="sf_number_values", component="Pivot",
         v1={"aggregateExpression": e("COUNT(amount)"), "pivotColumn": e("year"),
             "pivotColumnValues": [e("2023"), e("2024")], "expressions": [], "inputAlias": "in0"},
         sql="SELECT * FROM {in0} PIVOT(COUNT(amount) FOR year IN (2023, 2024))"),
]

# Names v1 quoted (FabricSpec.quoteKeywordIdentifier): a reserved keyword (order, int, for), a name with a space, a
# legacy column group. "input" renames the sales columns; "schema" is what the upgrade sees; "upgraded_sql" is set
# where the upgraded gem writes the same query differently.
_M1_SCHEMA = [("region", "String"), ("order", "String"), ("Sales Amount", "Integer")]
V1_CASES += [
    dict(id="db_keyword_and_space_columns", component="DbPivot",
         input="region, quarter AS `order`, amount AS `Sales Amount`", schema=_M1_SCHEMA,
         v1={"aggregateFunctions": [e("SUM", "int"), e("MAX", "Top Sale")], "valueColumn": e("Sales Amount"),
             "pivotColumn": e("order"), "pivotColumnValues": [e("Q1"), e("Q2")],
             "groupAliases": [e("region", "for")], "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region AS `for`, `order`, `Sales Amount` FROM {in0}) PIVOT (SUM(`Sales Amount`) AS `int`, MAX(`Sales Amount`) AS `Top Sale` FOR `order` IN ('Q1', 'Q2'))"),
    dict(id="db_keyword_pivot_column_in_rows", component="DbPivot",
         input="region, quarter AS `order`, amount AS `Sales Amount`", schema=_M1_SCHEMA,
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("Sales Amount"), "pivotColumn": e("order"),
             "pivotColumnValues": [e("Q1"), e("Q2")], "groupAliases": [e("region"), e("order")], "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, order, `order` AS __PIVOT_COL__, `Sales Amount` AS __VALUE_COL__ FROM {in0}) PIVOT (SUM(__VALUE_COL__) FOR __PIVOT_COL__ IN ('Q1', 'Q2'))",
         upgraded_sql="SELECT * FROM (SELECT region, `order`, `order` AS __PIVOT_COL__, `Sales Amount` AS __VALUE_COL__ FROM {in0}) PIVOT (SUM(__VALUE_COL__) FOR __PIVOT_COL__ IN ('Q1', 'Q2'))"),
    dict(id="db_legacy_keyword_column_group", component="DbPivot",
         input="region AS `order`, quarter, amount", schema=[("order", "String"), ("quarter", "String"),
                                                             ("amount", "Integer")],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1"), e("Q2")], "columnGroups": ["order"], "groupAliases": [],
             "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT `order`, quarter, amount FROM {in0}) PIVOT (SUM(amount) FOR quarter IN ('Q1', 'Q2'))"),
    dict(id="bq_keyword_and_space_columns", component="BQPivot",
         input="region, quarter AS `order`, amount AS `Sales Amount`", schema=_M1_SCHEMA,
         v1={"aggregateFunctions": [e("SUM", "int")], "valueColumn": e("Sales Amount"), "pivotColumn": e("order"),
             "pivotColumnValues": [e("Q1"), e("Q2")], "groupAliases": [e("region")], "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, `order`, `Sales Amount` FROM {in0}) PIVOT (SUM(`Sales Amount`) AS `int` FOR `order` IN ('Q1', 'Q2'))"),
    dict(id="duck_keyword_and_space_columns", component="DuckDBPivot",
         input='region, quarter AS "order", amount AS "Sales Amount"', schema=_M1_SCHEMA,
         v1={"aggregateFunctions": [e("SUM", "int")], "valueColumn": e("Sales Amount"), "pivotColumn": e("order"),
             "pivotColumnValues": [e("'Q1'"), e("'Q2'")], "groupAliases": [e("region")], "inputAlias": "in0"},
         sql="SELECT * FROM (SELECT region, \"order\", \"Sales Amount\" FROM {in0}) PIVOT (SUM(\"Sales Amount\") AS \"int\" FOR \"order\" IN ('Q1', 'Q2'))"),
]

# Old gems the new Pivot can't express: (component, v1 properties, refusal code, settings).
V1_REFUSALS = [
    dict(id="sf_post_pivot_expressions", component="Pivot", code="unsupportedSetting", settings=["expressions"],
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q1'")], "expressions": [e("region"), e("\"'Q1'\"", "q1")]}),
    dict(id="sf_count_star", component="Pivot", code="unsupportedSetting", settings=["aggregateExpression"],
         v1={"aggregateExpression": e("COUNT(*)"), "pivotColumn": e("quarter"), "pivotColumnValues": [e("'Q1'")]}),
    dict(id="sf_ratio", component="Pivot", code="unsupportedSetting", settings=["aggregateExpression"],
         v1={"aggregateExpression": e("SUM(a) / SUM(b)"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q1'")]}),
    dict(id="db_pivot_column_alias", component="DbPivot", code="unsupportedSetting", settings=["pivotColumn"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter", "q"),
             "pivotColumnValues": [e("Q1")], "groupAliases": [e("region")]}),
    dict(id="sf_identifier_value", component="Pivot", code="unsupportedSetting", settings=["pivotColumnValues"],
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("\"Q1\"")]}),
    dict(id="sf_function_value", component="Pivot", code="unsupportedSetting", settings=["pivotColumnValues"],
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("day"),
             "pivotColumnValues": [e("TO_DATE('2024-01-01')")]}),
    dict(id="db_sql_value_not_string", component="DbPivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("upper(q)")], "groupAliases": [e("region")], "isPivotColumnString": False}),
    dict(id="duck_bare_value_is_sql", component="DuckDBPivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1")], "groupAliases": [e("region")]}),
    dict(id="duck_double_quoted_value", component="DuckDBPivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("\"Q1\"")], "groupAliases": [e("region")], "isPivotColumnString": True}),
    dict(id="duck_separator_sql", component="DuckDBPivot", code="unsupportedSetting", settings=["separator"],
         v1={"aggregateFunctions": [e("STRING_AGG")], "valueColumn": e("product"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q1'")], "groupAliases": [e("region")], "separator": e("chr(44)")}),
    dict(id="db_incomplete", component="DbPivot", code="incomplete", settings=[],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [], "groupAliases": [e("region")]}),
    dict(id="sf_incomplete", component="Pivot", code="incomplete", settings=[],
         v1={"aggregateExpression": e(""), "pivotColumn": e("quarter"), "pivotColumnValues": [e("'Q1'")]}),
    dict(id="db_jinja_config_column", component="DbPivot", code="unsupportedSetting",
         settings=["groupAliases", "pivotColumn"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("{{ var('pc') }}"),
             "pivotColumnValues": [e("Q1")], "groupAliases": [e("{{ var('r') }}")]}),
    # strings the old gem's warehouse reads in a way the new Pivot can't reproduce exactly
    dict(id="db_doubled_quote_value", component="DbPivot", code="unsupportedSetting", settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'a''b'")], "groupAliases": [e("region")]}),
    dict(id="db_unquoted_value_unknown_escape", component="DbPivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q\\6")], "groupAliases": [e("region")]}),
    dict(id="db_unquoted_value_with_quote", component="DbPivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("it's")], "groupAliases": [e("region")]}),
    dict(id="db_separator_unknown_escape", component="DbPivot", code="unsupportedSetting", settings=["separator"],
         v1={"aggregateFunctions": [e("CONCAT_WS")], "valueColumn": e("product"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1")], "groupAliases": [e("region")], "separator": e("'\\b'")}),
    dict(id="bq_doubled_quote_value", component="BQPivot", code="unsupportedSetting", settings=["pivotColumnValues"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'a''b'")], "groupAliases": [e("region")]}),
    dict(id="sf_unknown_escape", component="Pivot", code="unsupportedSetting", settings=["pivotColumnValues"],
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("'Q\\6'")]}),
    # Snowflake names a column after a string value with its quotes: a value of the other type would rename it
    dict(id="sf_text_value_on_number_column", component="Pivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("year"),
             "pivotColumnValues": [e("'2023'")]}),
    dict(id="sf_number_value_on_text_column", component="Pivot", code="unsupportedSetting",
         settings=["pivotColumnValues"],
         v1={"aggregateExpression": e("SUM(amount)"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("2023")]}),
    dict(id="db_value_column_alias", component="DbPivot", code="unsupportedSetting", settings=["valueColumn"],
         v1={"aggregateFunctions": [e("SUM")], "valueColumn": e("amount", "amt"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1")], "groupAliases": [e("region")]}),
    dict(id="bq_name_with_backtick", component="BQPivot", code="unsupportedSetting", settings=["aggregateFunctions"],
         v1={"aggregateFunctions": [e("SUM", "a`b")], "valueColumn": e("amount"), "pivotColumn": e("quarter"),
             "pivotColumnValues": [e("Q1")], "groupAliases": [e("region")]}),
    dict(id="not_a_pivot", component="Union", code="notSupported", settings=[], v1={}),
]


# ------------------------------------------------------------------------------------------------- new gems

def x(text, alias=None):
    out = {"expression": {"expression": text}}
    if alias is not None:
        out["alias"] = alias
    return out


def fixed(column, *values):
    return {"column": x(column), "valuesMode": "fixed", "values": [v if isinstance(v, dict) else x(v) for v in values]}


def all_values(column):
    return {"column": x(column), "valuesMode": "all", "values": []}


def calc(calculation, column=None, alias=None, expression=None):
    out = {"calculation": calculation}
    if column is not None:
        out["column"] = x(column)
    if expression is not None:
        out["expression"] = x(expression)
    if alias is not None:
        out["alias"] = alias
    return out


# Settings per macro form: rows, pivotColumns, values, filters, separator, output (macro arguments).
FORMS = [
    dict(id="native_rows", rows=[x("region")], pivotColumns=[fixed("quarter", "Q1", "Q2")],
         values=[calc("sum", "amount")], filters=[], separator=", ", output={"grandTotals": False}),
    dict(id="totals_escaping_two_calcs", rows=[x("region")],
         pivotColumns=[fixed("quarter", "Q1", "Q'4", 'say "hi"', "Q\\6")],
         values=[calc("sum", "amount"), calc("count", "amount")], filters=[], separator=", ",
         output={"emptyCells": "zero"}),
    dict(id="names_filters_calcs", rows=[x("region"), x("product", "item")],
         pivotColumns=[fixed("quarter", "Q1", x("Q2", "second"))],
         values=[calc("pctRow", "amount", "share"), calc("distinctAll", "amount", "kinds"),
                 calc("custom", "amount", "doubled", "SUM(amount) * 2")],
         filters=[{"column": x("year"), "values": ["2023", "2024"]}], separator=", ",
         output={"grandTotals": False, "columnNames": "value_calc", "nameSeparator": " / "}),
    dict(id="concat_safe_names_pct_col", rows=[x("region")], pivotColumns=[fixed("quarter", "Q1", "Q'4")],
         values=[calc("concat", "product"), calc("pctCol", "amount")], filters=[], separator="'; ",
         output={"safeNames": True, "emptyCells": "value", "emptyValue": "0"}),
    dict(id="all_values", rows=[x("region")], pivotColumns=[all_values("quarter")],
         values=[calc("sum", "amount")], filters=[], separator=", ", output={"grandTotals": False}),
    dict(id="all_values_two_fields_totals", rows=[x("region")],
         pivotColumns=[all_values("year"), fixed("quarter", "Q1", "Q2")],
         values=[calc("max", "amount", "top")], filters=[{"column": x("product"), "values": ["a", "b"]}],
         separator=", ", output={}),
    dict(id="all_values_none_left", rows=[x("region")], pivotColumns=[all_values("quarter")],
         values=[calc("sum", "amount")], filters=[{"column": x("product"), "values": ["zzz"]}], separator=", ",
         output={"grandTotals": False}),
]
