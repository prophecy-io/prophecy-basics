"""Shared fixtures of the Pivot tests: a small sales table per warehouse and new-gem settings per macro form. The
DuckDB tests run them here; the same cases run on the QA warehouses by hand.
"""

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


# Settings per macro form: rows, columns, values, filters, separator, output (macro arguments).
FORMS = [
    dict(id="native_rows", rows=[x("region")], columns=[fixed("quarter", "Q1", "Q2")],
         values=[calc("sum", "amount")], filters=[], separator=", ", output={"grandTotals": False}),
    dict(id="totals_escaping_two_calcs", rows=[x("region")],
         columns=[fixed("quarter", "Q1", "Q'4", 'say "hi"', "Q\\6")],
         values=[calc("sum", "amount"), calc("count", "amount")], filters=[], separator=", ",
         output={"emptyCells": "zero"}),
    dict(id="names_filters_calcs", rows=[x("region"), x("product", "item")],
         columns=[fixed("quarter", "Q1", x("Q2", "second"))],
         values=[calc("pctRow", "amount", "share"), calc("distinctAll", "amount", "kinds"),
                 calc("custom", "amount", "doubled", "SUM(amount) * 2")],
         filters=[{"column": x("year"), "values": ["2023", "2024"]}], separator=", ",
         output={"grandTotals": False, "columnNames": "value_calc", "nameSeparator": " / "}),
    dict(id="concat_safe_names_pct_col", rows=[x("region")], columns=[fixed("quarter", "Q1", "Q'4")],
         values=[calc("concat", "product"), calc("pctCol", "amount")], filters=[], separator="'; ",
         output={"safeNames": True, "emptyCells": "value", "emptyValue": "0"}),
    dict(id="all_values", rows=[x("region")], columns=[all_values("quarter")],
         values=[calc("sum", "amount")], filters=[], separator=", ", output={"grandTotals": False}),
    dict(id="all_values_two_fields_totals", rows=[x("region")],
         columns=[all_values("year"), fixed("quarter", "Q1", "Q2")],
         values=[calc("max", "amount", "top")], filters=[{"column": x("product"), "values": ["a", "b"]}],
         separator=", ", output={}),
    dict(id="all_values_none_left", rows=[x("region")], columns=[all_values("quarter")],
         values=[calc("sum", "amount")], filters=[{"column": x("product"), "values": ["zzz"]}], separator=", ",
         output={"grandTotals": False}),
]
