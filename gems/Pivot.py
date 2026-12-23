import ast
import copy
import dataclasses
import json
import re
from dataclasses import dataclass, field

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *

# The PivotBuilder atom under its plain kind "PivotBuilder" arrived in ComponentBuilderPython 1.8.88.dev4 (1.8.88.dev3
# names it Atoms.PivotBuilder), the rules API in 1.8.88. ColumnSelector is new in 1.8.88.dev4 as well, so it tells
# dev4 from dev3. On an older CBP the module still imports (so the rest of prophecy_basics loads); the dialog says what
# it needs.
_NEEDS_CBP = "The Pivot gem needs ComponentBuilderPython 1.8.88.dev4 or later"
try:
    from prophecy.cb.ui.uispec import ColumnSelector as _Dev4Marker, PivotBuilder  # noqa: F401
except ImportError:  # CBP older than 1.8.88.dev4
    PivotBuilder = None
try:
    from prophecy.cb.sql.MacroBuilderBase import InputPortRule, PropertyRule
    _HAS_RULES_API = True
except ImportError:  # older CBP
    InputPortRule = PropertyRule = None
    _HAS_RULES_API = False


# Properties: the JSON shape native Pivot v2 stored (rows, pivotColumns, values, filters, separator, output), with
# pivotColumns named columns as in the UI (the PivotBuilder's pivotColumns binding points at it), so the
# frontend's PivotBuilder works unchanged. Each nested level is its own module-level dataclass: PythonCompiler parses
# only X, X[Y] and X[Y[Z]] annotations, and the sandbox rebuilds only module-level dataclasses.

@dataclass(frozen=True)
class ExprText:
    expression: str = ""
    _row_id: Optional[str] = None


@dataclass(frozen=True)
class PExpr:
    """An aliased expression, as the PivotBuilder atom writes it: {"expression": {"expression": "<sql>"}, "alias"}."""
    expression: ExprText = field(default_factory=ExprText)
    alias: Optional[str] = None
    description: Optional[str] = None
    _row_id: Optional[str] = None


@dataclass(frozen=True)
class PivotColumn:
    """A Columns field: values are raw ("Q1", not "'Q1'"); a value's alias is its output name."""
    column: PExpr = field(default_factory=PExpr)
    valuesMode: str = "all"
    values: List[PExpr] = field(default_factory=list)


@dataclass(frozen=True)
class PivotValue:
    calculation: str = "sum"
    column: Optional[PExpr] = None
    expression: Optional[PExpr] = None  # custom
    alias: Optional[str] = None


@dataclass(frozen=True)
class PivotFilter:
    column: PExpr = field(default_factory=PExpr)
    values: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class PivotOutput:
    grandTotals: Optional[bool] = None  # absent: on unless Rows is *
    columnNames: Optional[str] = None  # "value_calc" | "calc_value"; absent: Automatic (the warehouse's names)
    nameSeparator: str = " - "
    safeNames: bool = False
    emptyCells: Optional[str] = None  # "zero" | "value"
    emptyValue: str = ""
    # set on a Pivot upgraded from the old native Snowflake Pivot: keeps the names native PIVOT gave ('Q1', with the
    # quotes) instead of Q1 in upper case; not shown in the dialog, left out of the macro call when not set
    nativeNames: Optional[bool] = None


if _HAS_RULES_API:
    _ALL_VALUES_RULE = PropertyRule(path="columns[*].valuesMode", op="==", value="all")
    _ALL_VALUES_INPUT = InputPortRule(ports=[0], kind="table", when=_ALL_VALUES_RULE)
else:
    _ALL_VALUES_RULE = _ALL_VALUES_INPUT = None

ALL_COLUMNS = "*"
VALUES_ALL = "all"
VALUES_FIXED = "fixed"
COLUMN_NAMES = ("value_calc", "calc_value")
EMPTY_CELLS = ("zero", "value")

# What the PivotBuilder offers. "dialects" limits an entry to those warehouses (the backend filters the list per
# project); without it, every warehouse.
PIVOT_CALCULATIONS = [
    {"value": "sum", "label": "Sum of", "inputTypes": ["number"], "needsSeparator": False},
    {"value": "avg", "label": "Average of", "inputTypes": ["number"], "needsSeparator": False},
    {"value": "min", "label": "Min of", "inputTypes": [], "needsSeparator": False},
    {"value": "max", "label": "Max of", "inputTypes": [], "needsSeparator": False},
    {"value": "count", "label": "Count of", "inputTypes": [], "needsSeparator": False},
    {"value": "countAll", "label": "Count (incl. empty) of", "inputTypes": [], "needsSeparator": False},
    {"value": "distinct", "label": "Count distinct of", "inputTypes": [], "needsSeparator": False},
    {"value": "distinctAll", "label": "Count distinct (incl. empty) of", "inputTypes": [], "needsSeparator": False},
    {"value": "pctCol", "label": "% of column total of", "inputTypes": ["number"], "needsSeparator": False},
    {"value": "pctRow", "label": "% of row total of", "inputTypes": ["number"], "needsSeparator": False},
    {"value": "stddev", "label": "Standard deviation of", "inputTypes": ["number"], "needsSeparator": False},
    {"value": "variance", "label": "Variance of", "inputTypes": ["number"], "needsSeparator": False},
    {"value": "first", "label": "First of", "inputTypes": [], "needsSeparator": False, "dialects": ["Databricks"]},
    {"value": "last", "label": "Last of", "inputTypes": [], "needsSeparator": False, "dialects": ["Databricks"]},
    {"value": "concat", "label": "Concatenation of", "inputTypes": ["string"], "needsSeparator": True},
    {"value": "custom", "label": "Custom", "inputTypes": [], "needsSeparator": False},
]
CALCULATION_KEYS = [c["value"] for c in PIVOT_CALCULATIONS]

# Old (native) Pivot kinds and their warehouse.
V1_SNOWFLAKE = "Pivot"
V1_DATABRICKS = "DbPivot"
V1_BIGQUERY = "BQPivot"
V1_DUCKDB = "DuckDBPivot"
V1_COMPONENTS = (V1_SNOWFLAKE, V1_DATABRICKS, V1_BIGQUERY, V1_DUCKDB)

_JINJA = ("{{", "{%", "{#")
_IDENT = r"[A-Za-z_][A-Za-z0-9_$]*"
_PART = r'(?:"(?:[^"]|"")+"|`[^`]+`|[A-Za-z_][A-Za-z0-9_$]*)'
_PLAIN_COLUMN = re.compile(r"^\s*(" + _PART + r"(?:\." + _PART + r")*)\s*$")
_FUNCTION_CALL = re.compile(r"(?is)\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(\s*(DISTINCT\s+)?(.*?)\s*\)\s*")
_LISTAGG_ARGS = re.compile(r"(?s)(.+?)\s*,\s*'((?:[^']|'')*)'\s*")
_NUMBER = re.compile(r"-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?")

# FabricSpec.quoteKeywordIdentifier's COMMON_KEYWORDS_PATTERN, which the native gems quoted names with (Databricks,
# BigQuery and DuckDB add no keywords of their own). Kept in step with macros/Pivot.sql pivot_is_keyword.
_COMMON_KEYWORDS = re.compile(
    r"(?:BY|ON|OR|FOLLOWING|ROWS|UNION|ORDER|IN|AND|AS|WHEN|MINUS|NULL|INTERSECT|BETWEEN|NOT|OF|GROUP|FROM|SELECT|ALL"
    r"|THEN|EXISTS|CHECK|WHERE|VIEW|ELSE|HAVING|DISTINCT|ANY|IS|CASE|WITH|LIKE|CURRENT|INT|RLIKE|FOR|NUMERIC|NATURAL"
    r"|EXTRACT|USING)", re.IGNORECASE)
_UNQUOTED_IDENTIFIER = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
_BACKTICK_IDENTIFIER = re.compile(r"`(?:``|[^`])*`")
_DOUBLE_QUOTE_IDENTIFIER = re.compile(r'(?:"[^"]*")+')
# What a backslash escape means in a string literal, where all the warehouses agree; others are refused.
_ESCAPES = {"'": "'", '"': '"', "\\": "\\", "n": "\n", "t": "\t", "r": "\r"}


class Pivot(MacroSpec):
    name: str = "Pivot"
    projectName: str = "prophecy_basics"
    category: str = "Transform"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = True

    # "All values" reads the distinct values when the model runs: the output columns depend on the data, and the
    # input is split into its own table so run_query can read it (Prophecy's planner sets _inputRelations; the call gets input_relations=[...]).
    isDynamicOutput = _ALL_VALUES_RULE
    materializedInputPorts = _ALL_VALUES_INPUT
    # The native Pivot kinds this gem replaces (migrateFrom maps their properties).
    replaces = list(V1_COMPONENTS)

    @dataclass(frozen=True)
    class PivotProperties(MacroProperties):
        relation_name: List[str] = field(default_factory=list)
        schema: str = ""  # the input's columns with their types, kept by onChange
        rows: List[PExpr] = field(default_factory=list)
        columns: List[PivotColumn] = field(default_factory=list)
        values: List[PivotValue] = field(default_factory=list)
        filters: List[PivotFilter] = field(default_factory=list)
        separator: str = ", "
        output: PivotOutput = field(default_factory=lambda: PivotOutput())  # Prophecy reads a lambda factory, not a class
        _inputRelations: List[Optional[str]] = field(default_factory=list)  # set by Prophecy's planner only; apply() writes input_relations=

    # ------------------------------------------------------------------------------------------ helpers

    def get_relation_names(self, component: Component, context: SqlContext):
        relation_name = []
        for input_port in component.ports.inputs:
            if input_port.slug and not re.match(r'^in\d+$', input_port.slug):
                relation_name.append(input_port.slug)
            else:
                upstream_label = ""
                for connection in context.graph.connections:
                    if connection.targetPort == input_port.id:
                        upstream_node = context.graph.nodes.get(connection.source)
                        if upstream_node is not None and upstream_node.label is not None:
                            upstream_label = upstream_node.label
                relation_name.append(upstream_label)
        return relation_name

    @staticmethod
    def _parse_port_schema(schema):
        if schema is None or (isinstance(schema, str) and not schema.strip()):
            return None
        if isinstance(schema, dict):
            return schema
        raw = str(schema)
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            try:
                return json.loads(raw.replace("'", '"'))
            except json.JSONDecodeError:
                return ast.literal_eval(raw)

    @staticmethod
    def _schema_fields(schema) -> List[dict]:
        """[{"name", "dataType"}] from a port schema ({"fields": [...]}), a list of fields, or their JSON."""
        parsed = Pivot._parse_port_schema(schema)
        if parsed is None:
            return []
        fields = parsed.get("fields", []) if isinstance(parsed, dict) else parsed
        out = []
        for f in fields or []:
            if not isinstance(f, dict) or f.get("name") is None:
                continue
            data_type = f.get("dataType")
            if isinstance(data_type, dict):
                data_type = data_type.get("type")
            out.append({"name": f["name"], "dataType": data_type if data_type is not None else ""})
        return out

    @staticmethod
    def _text(e) -> str:
        """The SQL text of a PExpr, an expression map, or a string."""
        if e is None:
            return ""
        if isinstance(e, PExpr):
            return (e.expression.expression if isinstance(e.expression, ExprText) else str(e.expression or "")) or ""
        if isinstance(e, ExprText):
            return e.expression or ""
        if isinstance(e, dict):
            inner = e.get("expression")
            if isinstance(inner, dict):
                return str(inner.get("expression") or "")
            return "" if inner is None else str(inner)
        return str(e)

    @staticmethod
    def _alias(e) -> Optional[str]:
        a = e.alias if isinstance(e, PExpr) else (e.get("alias") if isinstance(e, dict) else None)
        return a if isinstance(a, str) and a.strip() else None

    @staticmethod
    def _has_jinja(text) -> bool:
        return isinstance(text, str) and any(j in text for j in _JINJA)

    @staticmethod
    def _uses_column(expression: str, column: str) -> bool:
        """Whether a custom calculation names its column (also qualified, in0.amount), as the macro splits it."""
        written = column.strip()
        if not written:
            return False
        match = _PLAIN_COLUMN.match(written)
        own = re.search(_PART + r"$", written).group(0) if match else written
        own = own.strip('`"') if match else own
        pattern = r"(?<![A-Za-z0-9_$`\".])(?:(?:" + _IDENT + r"|`[^`]+`|\"[^\"]+\")\.)?(?:" + re.escape(own) + \
                  r"|`" + re.escape(own) + r"`|\"" + re.escape(own) + r"\")(?![A-Za-z0-9_$`\"])"
        flags = 0 if ('"' in written or '`' in written) else re.IGNORECASE
        return re.search(pattern, expression, flags) is not None

    # ------------------------------------------------------------------------------------------ dialog

    def dialog(self) -> Dialog:
        if PivotBuilder is None:
            raise RuntimeError(_NEEDS_CBP + " (the PivotBuilder atom).")
        # The builder draws its own collapsed "Advanced · Column names and empty cells" card from values, separator
        # and output. Its kind is plain PivotBuilder (a Pivot-only component; the Atoms. prefix marks reusable base
        # atoms).
        builder = PivotBuilder(pivotColumns="columns", calculations=PIVOT_CALCULATIONS)
        return Dialog("Pivot").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(allowInputAddOrDelete=False), "content")
            .addColumn(builder, "5fr")
        )

    # ------------------------------------------------------------------------------------------ validate

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(Pivot, self).validate(context, component)
        props = component.properties

        def error(path, message):
            diagnostics.append(Diagnostic(path, message, SeverityLevelEnum.Error))

        def warning(path, message):
            diagnostics.append(Diagnostic(path, message, SeverityLevelEnum.Warning))

        def no_jinja(path, text, what):
            if self._has_jinja(text):
                error(path, f"{what} can't use Jinja ({{{{, {{% or {{#}}).")

        try:
            fields = [(f["name"], f["dataType"]) for f in self._schema_fields(props.schema)]
        except (ValueError, SyntaxError, TypeError):
            fields = []  # an unreadable schema: no type warnings rather than a failed validate
        rows = list(props.rows or [])
        row_texts = [self._text(r).strip() for r in rows]
        for i, t in enumerate(row_texts):
            if not t:
                error(f"properties.rows[{i}]", "Choose a column or remove the row.")
            # the macro receives expressions as strings and writes them as they are: dbt doesn't render Jinja in them
            no_jinja(f"properties.rows[{i}]", t, "A Rows expression")
            no_jinja(f"properties.rows[{i}].alias", self._alias(rows[i]), "A Rows name")
        if ALL_COLUMNS in row_texts and len(row_texts) > 1:
            error("properties.rows", "All columns (*) can't be combined with other Rows.")

        columns = list(props.columns or [])
        if not columns:
            error("properties.columns", "Add at least one Columns field.")
        for i, c in enumerate(columns):
            path = f"properties.columns[{i}]"
            column = self._text(c.column).strip()
            if not column:
                error(f"{path}.column", "Choose the column to pivot.")
            no_jinja(f"{path}.column", column, "A Columns field")
            mode = c.valuesMode or VALUES_ALL
            if mode not in (VALUES_ALL, VALUES_FIXED):
                error(f"{path}.valuesMode", f"Values mode must be '{VALUES_ALL}' or '{VALUES_FIXED}'.")
            if mode == VALUES_ALL:
                continue
            values = list(c.values or [])
            if not values:
                error(f"{path}.values", "Add at least one value, or use all values.")
            kind = _pivot_kind(fields, column) if column else "unknown"
            seen = set()
            for j, v in enumerate(values):
                raw = self._text(v)
                if not raw.strip():
                    error(f"{path}.values[{j}]", "Write a value or remove it.")
                elif raw in seen:
                    error(f"{path}.values[{j}]", f"The value {raw} is listed twice.")
                elif not self._has_jinja(raw) and not _value_fits(kind, raw):
                    # the macro writes it as text: Databricks then matches no row (a NULL column), Snowflake and
                    # BigQuery reject the comparison when the model runs
                    warning(f"{path}.values[{j}]",
                            f"{column} holds {'numbers' if kind == 'number' else 'true/false'}, so '{raw.strip()}' "
                            f"won't match any row: its columns will be empty (NULL), or the run fails on some warehouses.")
                seen.add(raw)
                no_jinja(f"{path}.values[{j}]", raw, "A value")
                no_jinja(f"{path}.values[{j}].alias", self._alias(v), "A value's name")

        values = list(props.values or [])
        if not values:
            error("properties.values", "Add at least one value to calculate.")
        for i, v in enumerate(values):
            path = f"properties.values[{i}]"
            if v.calculation not in CALCULATION_KEYS:
                error(f"{path}.calculation", f"'{v.calculation}' isn't a Pivot calculation.")
                continue
            column = self._text(v.column).strip()
            if v.calculation == "custom":
                expression = self._text(v.expression).strip()
                if not expression:
                    error(f"{path}.expression", "Write the custom calculation.")
                elif not column:
                    error(f"{path}.column", "Choose the column the custom calculation uses, so it can be split by column.")
                elif not self._uses_column(expression, column):
                    error(f"{path}.expression", f"Use {column} in the custom calculation, so it can be split by column.")
            elif not column:
                error(f"{path}.column", "Choose the column to calculate.")
            no_jinja(f"{path}.column", column, "A calculation's column")
            no_jinja(f"{path}.expression", self._text(v.expression), "A custom calculation")
            no_jinja(f"{path}.alias", v.alias, "A calculation's name")

        for i, f in enumerate(props.filters or []):
            path = f"properties.filters[{i}]"
            if not self._text(f.column).strip():
                error(f"{path}.column", "Choose the column to filter on.")
            no_jinja(f"{path}.column", self._text(f.column), "A filter column")
            if not list(f.values or []):
                error(f"{path}.values", "Add at least one value to keep.")
            filter_column = self._text(f.column).strip()
            filter_kind = _pivot_kind(fields, filter_column) if filter_column else "unknown"
            for j, raw in enumerate(f.values or []):
                no_jinja(f"{path}.values[{j}]", raw, "A filter value")
                if not self._has_jinja(raw) and not _value_fits(filter_kind, raw):
                    # pivot_literal writes it as text: Databricks compares it as NULL and keeps no row for it,
                    # Snowflake and BigQuery reject the comparison when the model runs
                    warning(f"{path}.values[{j}]",
                            f"{filter_column} holds {'numbers' if filter_kind == 'number' else 'true/false'}, so "
                            f"'{(raw or '').strip()}' won't match any row: the filter keeps no row for it, or the run "
                            f"fails on some warehouses.")

        output = props.output or PivotOutput()
        if output.columnNames not in (None, "") + COLUMN_NAMES:
            error("properties.output.columnNames", "Column names must be value_calc, calc_value or Automatic.")
        if output.emptyCells not in (None, "") + EMPTY_CELLS:
            error("properties.output.emptyCells", "Empty cells must be zero or value.")
        if output.emptyCells == "value":
            empty = (output.emptyValue or "").strip()
            numeric = [_calculation_label(v, self._text(v.column)) for v in values if _gives_number(fields, v, self._text(v.column))]
            if numeric and not _NUMBER.fullmatch(empty) and not self._has_jinja(empty):
                shown = ", ".join(numeric[:3]) + (", ..." if len(numeric) > 3 else "")
                if not empty:
                    warning("properties.output.emptyValue",
                            f"Write the value for empty cells, or choose Leave empty: left blank, empty cells get an "
                            f"empty text and the columns of {shown} become text (String) instead of numbers.")
                else:
                    warning("properties.output.emptyValue",
                            f"'{empty}' isn't a number, so the columns of {shown} become text (String) instead of "
                            f"numbers. Use a number such as 0 to keep them numeric.")
        no_jinja("properties.separator", props.separator, "The separator")
        no_jinja("properties.output.nameSeparator", output.nameSeparator, "The name separator")
        no_jinja("properties.output.emptyValue", output.emptyValue, "The empty-cell value")
        return diagnostics

    # ------------------------------------------------------------------------------------------ onChange

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        fields_array = self._schema_fields(newState.ports.inputs[0].schema) if newState.ports.inputs else []
        newProperties = dataclasses.replace(
            newState.properties,
            schema=json.dumps(fields_array) if fields_array else (newState.properties.schema or ""),
            relation_name=self.get_relation_names(newState, context),
        )
        return newState.bindProperties(newProperties)

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        fields_array = self._schema_fields(component.ports.inputs[0].schema) if component.ports.inputs else []
        newProperties = dataclasses.replace(
            component.properties,
            schema=json.dumps(fields_array) if fields_array else (component.properties.schema or ""),
            relation_name=self.get_relation_names(component, context),
        )
        return component.bindProperties(newProperties)

    # ------------------------------------------------------------------------------------------ code

    @staticmethod
    def _expr_json(e) -> Optional[dict]:
        """A PExpr as the macro (and the atom) reads it; empty keys left out."""
        if e is None:
            return None
        out = {"expression": {"expression": Pivot._text(e)}}
        alias = Pivot._alias(e)
        if alias is not None:
            out["alias"] = alias
        if isinstance(e, PExpr) and e.description:
            out["description"] = e.description
        return out

    @staticmethod
    def _plain(props) -> dict:
        """The structured properties as plain lists and dicts (the macro's arguments)."""
        output = props.output or PivotOutput()
        values = []
        for v in props.values or []:
            entry = {"calculation": v.calculation}
            if v.column is not None:
                entry["column"] = Pivot._expr_json(v.column)
            if v.expression is not None:
                entry["expression"] = Pivot._expr_json(v.expression)
            if v.alias:
                entry["alias"] = v.alias
            values.append(entry)
        return {
            "rows": [Pivot._expr_json(r) for r in props.rows or []],
            "columns": [{"column": Pivot._expr_json(c.column), "valuesMode": c.valuesMode or VALUES_ALL,
                         "values": [Pivot._expr_json(x) for x in c.values or []]}
                        for c in props.columns or []],
            "values": values,
            "filters": [{"column": Pivot._expr_json(f.column), "values": [str(x) for x in f.values or []]}
                        for f in props.filters or []],
            "output": {k: v for k, v in dataclasses.asdict(output).items() if v is not None},
        }

    def apply(self, props: PivotProperties) -> str:
        plain = self._plain(props)
        schema = self._schema_fields(props.schema)
        # named, so the call reads on its own (code to visual maps `name=value` arguments by name)
        arguments = [
            "relation_name=" + str(list(props.relation_name or [])),
            "schema=" + str(schema),
            "rows=" + str(plain["rows"]),
            "columns=" + str(plain["columns"]),
            "values=" + str(plain["values"]),
            "filters=" + str(plain["filters"]),
            "separator=" + repr(props.separator if props.separator is not None else ", "),
            "output=" + str(plain["output"]),
        ]
        # the planner's split inputs, as a keyword argument the unplanner can find; left out when nothing is split
        if props._inputRelations:
            arguments.append("input_relations=" + self._input_relations_arg(props._inputRelations))
        return f"{{{{ {self.projectName}.{self.name}({', '.join(arguments)}) }}}}"

    @staticmethod
    def _input_relations_arg(relations) -> str:
        """The planner's relations, one per input port: each a Jinja expression (ref('m'), source('s','t')) written
        unquoted, so dbt renders it and sees the dependency; none for a port that isn't split."""
        return "[" + ", ".join(_relation_text(r) for r in (relations or [])) + "]"

    # ------------------------------------------------------------------------------------------ code to visual

    @staticmethod
    def _literal(raw, default):
        """A macro argument's source text as a Python value: apply writes Python literals; JSON is read too."""
        if raw is None:
            return default
        if not isinstance(raw, str):
            return raw
        text = raw.strip()
        if not text:
            return default
        try:
            return ast.literal_eval(text)
        except (ValueError, SyntaxError):
            pass
        try:
            return json.loads(text)
        except ValueError:
            pass
        try:
            # Jinja literals: true / false / none
            return ast.literal_eval(re.sub(r"\btrue\b", "True", re.sub(r"\bfalse\b", "False",
                                                                     re.sub(r"\bnone\b|\bnull\b", "None", text))))
        except (ValueError, SyntaxError):
            return default

    @staticmethod
    def _pexpr(d) -> Optional[PExpr]:
        if d is None:
            return None
        if isinstance(d, PExpr):
            return d
        if isinstance(d, dict):
            inner = d.get("expression")
            row_id = inner.get("_row_id") if isinstance(inner, dict) else None
            return PExpr(expression=ExprText(Pivot._text(d), row_id), alias=Pivot._alias(d),
                         description=d.get("description") or None, _row_id=d.get("_row_id"))
        return PExpr(expression=ExprText(str(d)))

    @staticmethod
    def _output(d) -> PivotOutput:
        if isinstance(d, PivotOutput):
            return d
        d = d if isinstance(d, dict) else {}
        defaults = PivotOutput()
        return PivotOutput(
            grandTotals=d.get("grandTotals"),
            columnNames=d.get("columnNames") or None,
            nameSeparator=d.get("nameSeparator") if d.get("nameSeparator") is not None else defaults.nameSeparator,
            safeNames=bool(d.get("safeNames")) if d.get("safeNames") is not None else defaults.safeNames,
            emptyCells=d.get("emptyCells") or None,
            emptyValue=d.get("emptyValue") if d.get("emptyValue") is not None else defaults.emptyValue,
            nativeNames=True if d.get("nativeNames") is True else None,
        )

    @staticmethod
    def _properties_from(plain: dict, **extra) -> "Pivot.PivotProperties":
        """Properties from the v2 JSON shape (macro arguments, or a native Pivot v2 gem's properties)."""
        def as_list(v):
            return list(v) if isinstance(v, (list, tuple)) else []

        return Pivot.PivotProperties(
            rows=[Pivot._pexpr(r) for r in as_list(plain.get("rows"))],
            # columns; pivotColumns is what a native Pivot v2 gem and early package gems stored
            columns=[PivotColumn(column=Pivot._pexpr(c.get("column")) or PExpr(),
                                 valuesMode=c.get("valuesMode") or VALUES_ALL,
                                 values=[Pivot._pexpr(x) for x in as_list(c.get("values"))])
                     for c in as_list(plain["columns"] if plain.get("columns") is not None
                                      else plain.get("pivotColumns")) if isinstance(c, dict)],
            values=[PivotValue(calculation=v.get("calculation") or "",
                               column=Pivot._pexpr(v.get("column")),
                               expression=Pivot._pexpr(v.get("expression")),
                               alias=v.get("alias") or None)
                    for v in as_list(plain.get("values")) if isinstance(v, dict)],
            filters=[PivotFilter(column=Pivot._pexpr(f.get("column")) or PExpr(),
                                 values=[str(x) for x in as_list(f.get("values"))])
                     for f in as_list(plain.get("filters")) if isinstance(f, dict)],
            separator=plain.get("separator") if plain.get("separator") is not None else ", ",
            output=Pivot._output(plain.get("output")),
            **extra,
        )

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        p = self.convertToParameterMap(properties.parameters)
        schema = self._literal(p.get("schema"), [])
        plain = {
            "rows": self._literal(p.get("rows"), []),
            "columns": self._literal(p.get("columns") if p.get("columns") is not None else p.get("pivotColumns"), []),
            "values": self._literal(p.get("values"), []),
            "filters": self._literal(p.get("filters"), []),
            "separator": self._literal(p.get("separator"), ", "),
            "output": self._literal(p.get("output"), {}),
        }
        return self._properties_from(
            plain,
            relation_name=list(self._literal(p.get("relation_name"), []) or []),
            schema=json.dumps(self._schema_fields(schema)) if schema else "",
            # the planner's relations belong to one build; a reopened gem starts without them
            _inputRelations=[],
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        plain = self._plain(properties)
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", str(list(properties.relation_name or []))),
                MacroParameter("schema", str(self._schema_fields(properties.schema))),
                MacroParameter("rows", str(plain["rows"])),
                MacroParameter("columns", str(plain["columns"])),
                MacroParameter("values", str(plain["values"])),
                MacroParameter("filters", str(plain["filters"])),
                MacroParameter("separator", repr(properties.separator if properties.separator is not None else ", ")),
                MacroParameter("output", str(plain["output"])),
            ] + ([MacroParameter("input_relations", self._input_relations_arg(properties._inputRelations))]
                 if properties._inputRelations else []),
        )

    # -------------------------------------------------------------------------------------- replacing native Pivot

    def migrateFrom(self, component: str, properties: dict, inputFields: list) -> dict:
        """A native Pivot (one of `replaces`) as version 1 properties giving the same output; raises MigrationRefused
        when it can't be converted without changing what it computes."""
        fields = [(str(f[0]), str(f[1] or "")) for f in inputFields or []]
        plain = properties if isinstance(properties, dict) else {}
        return {"properties": _PivotMigration(component, plain, fields).run(), "gemVersion": 1}


def _relation_text(relation) -> str:
    """One planner relation as written in the macro call; none for a port that isn't split. A helper rather than an
    `x if c else y` inside the generator, which Prophecy's gem parser can't format."""
    if relation is None or not str(relation).strip():
        return "none"
    return str(relation).strip()


class MigrationRefused(Exception):
    """MigrationRefused(code, message, settings): code is notSupported | unsupportedSetting | incomplete. No __init__:
    Prophecy's gem parser reads an __init__ of a class with a base as annotated fields only."""

    @property
    def code(self) -> str:
        return self.args[0]

    @property
    def message(self) -> str:
        return self.args[1]

    @property
    def settings(self) -> list:
        return list(self.args[2])

    def __str__(self):
        return self.args[1]


def _as_list(v) -> list:
    return list(v) if isinstance(v, (list, tuple)) else []


def _v1_text(v) -> str:
    """Pivot._text of a saved (JSON) value."""
    if isinstance(v, dict):
        inner = v.get("expression")
        if isinstance(inner, dict):
            return str(inner.get("expression")) if bool(inner.get("expression")) else ""
        return "" if inner is None else str(inner)
    return "" if v is None else str(v)


def _v1_alias(v) -> Optional[str]:
    a = v.get("alias") if isinstance(v, dict) else None
    return a if isinstance(a, str) and a.strip() else None


def _expr(text: str, alias=None, description=None, row_id=None, text_row_id=None) -> dict:
    """A PExpr as the gem's properties store it."""
    return {"expression": {"expression": text, "_row_id": text_row_id}, "alias": alias, "description": description,
            "_row_id": row_id}


def _pexpr(v) -> Optional[dict]:
    """Pivot._pexpr of a saved (JSON) value."""
    if v is None:
        return None
    if isinstance(v, dict):
        inner = v.get("expression")
        text_row_id = inner.get("_row_id") if isinstance(inner, dict) else None
        description = v.get("description") if bool(v.get("description")) else None
        return _expr(_v1_text(v), _v1_alias(v), description, v.get("_row_id"), text_row_id)
    return _expr(str(v))


def _pexpr_or_empty(v) -> dict:
    e = _pexpr(v)
    return e if e is not None else _expr("")


def _with(e: dict, **changes) -> dict:
    """A copy of a PExpr with its text and/or alias changed."""
    out = dict(e)
    if "text" in changes:
        out["expression"] = {"expression": changes["text"], "_row_id": e["expression"]["_row_id"]}
    if "alias" in changes:
        out["alias"] = changes["alias"]
    return out


def _text_of(e: dict) -> str:
    return e["expression"]["expression"]


def _pivot_kind(fields: list, column: str) -> str:
    """macros/Pivot.sql pivot_field / pivot_kind: how the macro writes a value of the column."""
    def unquote(n):
        t = (n or "").strip()
        return t[1:-1] if len(t) >= 2 and t[0] == t[-1] and t[0] in "`\"" else t
    name = unquote(column)
    candidates = [name] + ([unquote(name.split(".")[-1])] if "." in name else [])
    found = None
    for c in candidates:
        for f in fields:
            if f[0].lower() == c.lower():
                found = f
                break
        if found is not None:
            break
    t = (found[1] if found is not None else "").strip().lower()
    if not t:
        return "unknown"
    if t.startswith(("string", "varchar", "char", "text")):
        return "text"
    if t in ("integer", "int", "long", "bigint", "short", "smallint", "byte", "tinyint", "double", "float", "real",
             "int64", "float64") or t.startswith(("decimal", "numeric", "number", "bignumeric")):
        return "number"
    if t in ("boolean", "bool"):
        return "boolean"
    if t == "date":
        return "date"
    if t.startswith("datetime"):
        return "datetime"
    if t.startswith("timestamp"):
        return "timestamp"
    return "unknown"


def _value_fits(kind: str, raw: str) -> bool:
    """Whether a fixed Columns value can match a number or boolean pivot column (pivot_literal writes anything else
    as text, which Databricks compares as NULL and other warehouses reject or never match)."""
    t = (raw or "").strip()
    if kind == "number":
        return _NUMBER.fullmatch(t) is not None
    if kind == "boolean":
        return t.lower() in ("true", "false")
    return True


# Calculations whose result is a number whatever the column's type; min/max/first/last follow their column.
_NUMBER_CALCULATIONS = ("sum", "avg", "count", "countAll", "distinct", "distinctAll", "pctCol", "pctRow", "stddev",
                        "variance")


def _calculation_label(v, column: str) -> str:
    """How the builder names a Values entry ("Sum of order_amount")."""
    labels = [c["label"] for c in PIVOT_CALCULATIONS if c["value"] == v.calculation]
    label = labels[0] if labels else v.calculation
    return (v.alias or f"{label} {column.strip()}").strip()


def _gives_number(fields: list, v, column: str) -> bool:
    """Whether a Values entry's cells are numbers (a text empty-cell value turns them into text)."""
    if v.calculation in _NUMBER_CALCULATIONS:
        return True
    if v.calculation in ("min", "max", "first", "last"):
        return _pivot_kind(fields, column) == "number"
    return False


def _macro_writes_string(kind: str, raw: str) -> bool:
    """Whether the macro's native PIVOT writes a raw value as a string literal (pivot_native / pivot_literal)."""
    t = raw.strip()
    is_number = _NUMBER.fullmatch(t) is not None
    is_bool = t.lower() in ("true", "false")
    if kind in ("text", "date", "timestamp", "datetime"):
        return True
    if kind == "number":
        return not is_number
    if kind == "boolean":
        return not is_bool
    return not (is_number or is_bool)


class _PivotMigration:
    """A native Pivot's saved properties as prophecy_basics.Pivot version 1 properties (port of native PivotV2's
    upgrade / upgradeSnowflake)."""

    def __init__(self, component: str, v1: dict, fields: list):
        self.component = component
        self.v1 = v1
        self.fields = fields

    def run(self) -> dict:
        if self.component not in V1_COMPONENTS:
            raise MigrationRefused("notSupported", f"A {self.component} gem can't be upgraded to Pivot.", [])
        # the old gem wrote its settings into the model, where dbt rendered {{ var(...) }}; the macro receives them as
        # strings and writes them as they are, so Jinja in any setting would reach the warehouse unrendered
        jinja = sorted(k for k, v in self.v1.items() if Pivot._has_jinja(json.dumps(v, default=str)))
        if jinja:
            self._refuse("This Pivot uses Jinja ({{ }}) in its settings, which the new Pivot can't render.", jinja)
        if self._spec_version() >= 2:
            props = self._copied()
        elif self.component == V1_SNOWFLAKE:
            props = self._snowflake()
        else:
            props = self._aggregate_functions()
        alias = self.v1.get("inputAlias")
        props["relation_name"] = [alias if isinstance(alias, str) and alias else "in0"]
        props["schema"] = json.dumps([{"name": n, "dataType": t} for n, t in self.fields]) if self.fields else ""
        return props

    def _spec_version(self) -> int:
        v = self.v1.get("specVersion")
        try:
            return int(v) if v is not None else 1
        except (TypeError, ValueError):
            return 1

    @staticmethod
    def _refuse(message, settings, code="unsupportedSetting"):
        raise MigrationRefused(code, message, list(settings))

    def _incomplete(self, what):
        # v1 passes its input through unchanged when a setting is missing; the new Pivot would fail instead
        self._refuse(f"This Pivot has no {what} yet, so it passes its input through unchanged. "
                     "Finish it or add a new Pivot.", [], code="incomplete")

    # ---------------------------------------------------------------------------------- reading v1 JSON

    def _text(self, key) -> str:
        v = self.v1.get(key)
        return "" if v is None else _v1_text(v).strip()

    @staticmethod
    def _v1_expr(v) -> Optional[dict]:
        e = _pexpr(v)
        if e is None:
            return None
        return dict(e, expression={"expression": _text_of(e).strip(), "_row_id": None})

    def _readable(self, v, setting) -> dict:
        e = self._v1_expr(v)
        if e is None:
            self._refuse(f"This Pivot has an empty entry in {setting}, which the new Pivot can't read.", [setting])
        return e

    # ---------------------------------------------------------------------------------- names (quoting as v1)

    def _quote_char(self) -> str:
        return '"' if self.component == V1_DUCKDB else "`"

    def _quote_keyword_identifier(self, identifier: str) -> str:
        """FabricSpec.quoteKeywordIdentifier for the old gem's warehouse, as v1 applied it."""
        q = self._quote_char()
        if _COMMON_KEYWORDS.fullmatch(identifier):
            return q + identifier.replace(q, q + q) + q
        if _UNQUOTED_IDENTIFIER.fullmatch(identifier):
            return identifier
        quoted = _DOUBLE_QUOTE_IDENTIFIER if q == '"' else _BACKTICK_IDENTIFIER
        if quoted.fullmatch(identifier):
            return identifier
        return q + identifier.replace(q, q + q) + q

    def _column(self, key) -> Optional[dict]:
        """The value or pivot column as v1 wrote it in the SQL (quoteKeywordIdentifierUnlessConfig)."""
        e = self._v1_expr(self.v1.get(key))
        if e is None or not _text_of(e) or self.component == V1_SNOWFLAKE:
            return e
        return _with(e, text=self._quote_keyword_identifier(_text_of(e)))

    def _name(self, alias: Optional[str], setting: str) -> Optional[str]:
        """A v1 name (a calculation's or a Rows field's alias) as the name it gave the column."""
        if alias is None or self.component == V1_SNOWFLAKE:
            return alias
        q = self._quote_char()
        written = self._quote_keyword_identifier(alias)
        name = written[1:-1].replace(q + q, q) if len(written) >= 2 and written[0] == q == written[-1] else written
        if self.component == V1_BIGQUERY and ("`" in name or "\\" in name):
            # v1 doubled a backtick, which BigQuery doesn't read as one; the macro escapes it as BigQuery does
            self._refuse(f"This Pivot has a name with a backtick or backslash ({alias}), which the new Pivot would "
                         "write differently.", [setting])
        return name

    # ---------------------------------------------------------------------------------- literals

    def _string_literal(self, code: str, setting: str) -> Optional[str]:
        """The value of `code` when it is one string literal, read as the old gem's warehouse reads it; None when it
        isn't one. What can't be read exactly is refused."""
        if not code or code[0] not in "'\"":
            return None
        q = code[0]
        if q == '"' and self.component not in (V1_DATABRICKS, V1_BIGQUERY):
            return None  # Snowflake and DuckDB: "x" is a name
        backslashes = self.component != V1_DUCKDB
        out, i, n = [], 1, len(code)
        while i < n:
            ch = code[i]
            if backslashes and ch == "\\":
                if i + 1 >= n:
                    return None
                nxt = code[i + 1]
                if nxt not in _ESCAPES:
                    self._refuse(f"This Pivot has a text ({code}) with the escape \\{nxt}, which the new Pivot can't "
                                 "reproduce exactly.", [setting])
                out.append(_ESCAPES[nxt])
                i += 2
            elif ch == q:
                if i + 1 < n and code[i + 1] == q:
                    if self.component in (V1_DATABRICKS, V1_BIGQUERY):
                        reads = "Databricks reads as two joined texts" if self.component == V1_DATABRICKS \
                            else "BigQuery rejects"
                        self._refuse(f"This Pivot has a text ({code}) with a doubled quote, which {reads}; "
                                     "the new Pivot can't reproduce it.", [setting])
                    out.append(q)
                    i += 2
                else:
                    return "".join(out) if i == n - 1 else None
            else:
                out.append(ch)
                i += 1
        return None

    def _refuse_sql_value(self, code):
        self._refuse(f"This Pivot has pivot values written as SQL ({code}), which the new Pivot can't express.",
                     ["pivotColumnValues"])

    def _pivot_value(self, entry):
        """A v1 pivot value as (a raw value, whether v1 wrote it as a string)."""
        e = self._readable(entry, "pivotColumnValues")
        code = _text_of(e)
        flag = self.v1.get("isPivotColumnString")
        # what v1 wrote: Databricks and BigQuery quote unquoted values unless told the column isn't text;
        # DuckDB only when told it is; Snowflake writes the values as SQL
        wraps = {V1_DATABRICKS: flag is not False, V1_BIGQUERY: flag is not False,
                 V1_DUCKDB: flag is True}.get(self.component, False)
        quoted = self._string_literal(code, "pivotColumnValues")
        if quoted is not None:
            return _with(e, text=quoted), True
        if code.startswith("'") or code.startswith('"'):
            # a quoted text v1 left as it was (DuckDB / Snowflake "x" is a name, not a string)
            self._refuse_sql_value(code)
        if wraps:
            # v1 wrote '<value>', which the warehouse reads with its escapes
            raw = self._string_literal("'" + code + "'", "pivotColumnValues")
            if raw is None:
                self._refuse_sql_value(code)
            # DuckDB dropped the value's name when it added the quotes
            alias = None if self.component == V1_DUCKDB else e["alias"]
            return _with(e, text=raw, alias=alias), True
        if _NUMBER.fullmatch(code) or code.lower() in ("true", "false"):
            return e, False
        self._refuse_sql_value(code)

    def _check_value_types(self, column: dict, values):
        """The macro writes a raw value by the pivot column's type; where that isn't how v1 wrote it, refused."""
        kind = _pivot_kind(self.fields, _text_of(column))
        for value, v1_string in values:
            raw = _text_of(value)
            if v1_string == _macro_writes_string(kind, raw):
                continue
            if kind == "unknown":
                written_as = "number" if _NUMBER.fullmatch(raw.strip()) else "boolean"
                if self.fields:
                    why = f"The type of this Pivot's pivot column {_text_of(column)} isn't known from its input"
                    then = ""
                else:
                    why = "This Pivot's input column types aren't known"
                    then = " Connect the input and upgrade again."
                self._refuse(f"{why}, so the new Pivot would write the text value {raw} as a {written_as}.{then}",
                             ["pivotColumnValues"])
            if self.component == V1_SNOWFLAKE:
                how = "as text" if v1_string else "without quotes"
                self._refuse(f"This Pivot writes the value {raw} {how} but the pivot column is {kind}, so the new "
                             "Pivot would name its column differently.", ["pivotColumnValues"])
            # elsewhere the column's type wins: the warehouse compares and names them alike

    def _pivot_columns(self) -> list:
        column = self._column("pivotColumn")
        if column is not None and column["alias"] is not None:
            self._refuse("This Pivot renames the pivot column, which the new Pivot doesn't support.", ["pivotColumn"])
        values = [self._pivot_value(v) for v in _as_list(self.v1.get("pivotColumnValues"))]
        if column is None or not _text_of(column):
            self._incomplete("pivot column")
        if not values:
            self._incomplete("pivot values")
        self._check_value_types(column, values)
        return [{"column": _with(column, alias=None), "valuesMode": VALUES_FIXED, "values": [v for v, _ in values]}]

    @staticmethod
    def _value(calculation, column, expression=None, alias=None) -> dict:
        return {"calculation": calculation, "column": column, "expression": expression, "alias": alias}

    @staticmethod
    def _props(rows, columns, values, separator) -> dict:
        return {"rows": rows, "columns": columns, "values": values, "filters": [], "separator": separator,
                "output": {"grandTotals": False, "columnNames": None, "nameSeparator": " - ", "safeNames": False,
                           "emptyCells": None, "emptyValue": ""}}

    # ---------------------------------------------------------------------------------- Databricks / BigQuery / DuckDB

    def _calculation_of_function(self, function: str) -> Optional[str]:
        f = function.strip().upper()
        common = {"SUM": "sum", "AVG": "avg", "MIN": "min", "MAX": "max", "COUNT": "count", "STDDEV": "stddev",
                  "VARIANCE": "variance"}
        if f in common:
            return common[f]
        if self.component == V1_DATABRICKS and f in ("FIRST", "LAST"):
            return f.lower()
        # v1 Databricks and BigQuery recognised CONCAT_WS / STRING_AGG only in capitals; DuckDB in any case
        if self.component == V1_DATABRICKS and function.strip() == "CONCAT_WS":
            return "concat"
        if (self.component == V1_BIGQUERY and function.strip() == "STRING_AGG") or \
                (self.component == V1_DUCKDB and f == "STRING_AGG"):
            return "concat"
        return None

    def _separator(self) -> str:
        code = self._text("separator")
        if not code:
            return ", "
        if self.component == V1_DUCKDB:
            # DuckDB v1 writes the separator as SQL
            raw = self._string_literal(code, "separator")
            if raw is None:
                self._refuse(f"This Pivot has a separator written as SQL ({code}), which the new Pivot can't express.",
                             ["separator"])
            return raw
        # Databricks / BigQuery v1 drop the separator's quotes and write it in '...', which the warehouse reads
        inner = code[1:-1] if len(code) >= 2 and code[0] == code[-1] and code[0] in "'\"" else code
        raw = self._string_literal("'" + inner + "'", "separator")
        if raw is None:
            self._refuse(f"This Pivot has a separator ({code}) that the new Pivot can't reproduce.", ["separator"])
        return raw

    def _group_row(self, entry) -> dict:
        e = self._readable(entry, "groupAliases")
        return _with(e, alias=self._name(e["alias"], "groupAliases"))

    def _column_group(self, name) -> dict:
        text = str(name)
        return _expr(self._quote_keyword_identifier(text) if text.strip() else text)

    def _group_rows(self) -> list:
        rows = [self._group_row(r) for r in _as_list(self.v1.get("groupAliases"))]
        if rows:
            return rows
        # gems saved before groupAliases: v1 filled them in from the column names, with quoteKeywordIdentifier
        return [self._column_group(n) for n in _as_list(self.v1.get("columnGroups"))]

    def _rows_naming(self, rows: list) -> list:
        """A Rows field that is the pivot or value column unquoted is written quoted (the same column)."""
        v1_raw = {self._text("pivotColumn"), self._text("valueColumn")}
        out = []
        for r in rows:
            text = _text_of(r)
            if text in v1_raw and self._quote_keyword_identifier(text) != text:
                r = _with(r, text=self._quote_keyword_identifier(text))
            out.append(r)
        return out

    def _aggregate_function(self, f, value_column) -> Optional[dict]:
        function = _v1_text(f).strip() if f is not None else ""
        if not function:
            return None
        alias = self._name(_v1_alias(f), "aggregateFunctions")
        calc = self._calculation_of_function(function)
        if calc is not None:
            return self._value(calc, value_column, alias=alias)
        column = _text_of(value_column) if value_column is not None else ""
        return self._value("custom", value_column, _expr(f"{function}({column})"), alias)

    def _aggregate_functions(self) -> dict:
        value_column = self._column("valueColumn")
        if value_column is not None and not _text_of(value_column):
            value_column = None
        if value_column is not None and value_column["alias"] is not None:
            # v1 wrote "<column> AS <name>" as the column's name, which the warehouse rejects
            self._refuse("This Pivot renames the value column, which the new Pivot doesn't support.", ["valueColumn"])
        values = []
        for f in _as_list(self.v1.get("aggregateFunctions")):
            value = self._aggregate_function(f, value_column)
            if value is not None:
                values.append(value)
        if value_column is None:
            self._incomplete("value column")
        if not values:
            self._incomplete("aggregate function")
        has_concat = any(v["calculation"] == "concat" for v in values)
        rows = self._rows_naming(self._group_rows())
        columns = self._pivot_columns()
        return self._props(rows, columns, values, self._separator() if has_concat else ", ")

    # ---------------------------------------------------------------------------------- Snowflake

    def _snowflake_value(self, aggregate: dict):
        code = _text_of(aggregate)
        alias = aggregate["alias"]

        def refuse():
            self._refuse(f"This Pivot has a calculation written as SQL ({code}) that the new Pivot can't express.",
                         ["aggregateExpression"])

        def col(c):
            return _expr(c.strip())

        def plain(c):
            return _PLAIN_COLUMN.fullmatch(c) is not None

        m = _FUNCTION_CALL.fullmatch(code)
        if not m:
            refuse()
        function, distinct, args = m.group(1), m.group(2), m.group(3)
        fn = function.upper()
        if fn == "COUNT" and distinct and plain(args):
            return self._value("distinct", col(args), alias=alias), None
        if distinct:
            refuse()
        if fn == "LISTAGG":
            la = _LISTAGG_ARGS.fullmatch(args)
            if la and plain(la.group(1)):
                separator = self._string_literal("'" + la.group(2) + "'", "aggregateExpression")
                if separator is None:
                    refuse()
                return self._value("concat", col(la.group(1)), alias=alias), separator
            if plain(args):
                return self._value("concat", col(args), alias=alias), ""
            refuse()
        if not plain(args):
            refuse()
        calc = self._calculation_of_function(fn)
        if calc is not None:
            return self._value(calc, col(args), alias=alias), None
        # another function of one column (MEDIAN(amount)): kept as written, with its column
        return self._value("custom", col(args), _expr(code.strip()), alias), None

    def _snowflake(self) -> dict:
        if _as_list(self.v1.get("expressions")):
            self._refuse("This Pivot selects expressions after pivoting, which the new Pivot doesn't support.",
                         ["expressions"])
        aggregate = self._v1_expr(self.v1.get("aggregateExpression"))
        if aggregate is None or not _text_of(aggregate):
            self._incomplete("aggregate expression")
        value, separator = self._snowflake_value(aggregate)
        return self._props([_expr(ALL_COLUMNS)], self._pivot_columns(), [value],
                           separator if separator is not None else ", ")

    # ---------------------------------------------------------------------------------- native Pivot v2 (copied)

    def _copied(self) -> dict:
        """A gem saved as native Pivot v2 has this gem's property shape (Pivot._properties_from)."""
        plain = self.v1
        columns = plain.get("columns") if plain.get("columns") is not None else plain.get("pivotColumns")
        out = plain.get("output") if isinstance(plain.get("output"), dict) else {}

        def or_none(v):
            return v if bool(v) else None

        def or_default(v, default):
            return default if v is None else v

        def pivot_column(c):
            return {"column": _pexpr_or_empty(c.get("column")),
                    "valuesMode": str(c.get("valuesMode")) if bool(c.get("valuesMode")) else VALUES_ALL,
                    "values": [_pexpr_or_empty(x) for x in _as_list(c.get("values"))]}

        def value(v):
            calculation = str(v.get("calculation")) if bool(v.get("calculation")) else ""
            return self._value(calculation, _pexpr(v.get("column")), _pexpr(v.get("expression")),
                               or_none(v.get("alias")))

        def pivot_filter(f):
            return {"column": _pexpr_or_empty(f.get("column")), "values": [str(x) for x in _as_list(f.get("values"))]}

        return {
            "rows": [_pexpr_or_empty(r) for r in _as_list(plain.get("rows"))],
            "columns": [pivot_column(c) for c in _as_list(columns) if isinstance(c, dict)],
            "values": [value(v) for v in _as_list(plain.get("values")) if isinstance(v, dict)],
            "filters": [pivot_filter(f) for f in _as_list(plain.get("filters")) if isinstance(f, dict)],
            "separator": or_default(plain.get("separator"), ", "),
            "output": {
                "grandTotals": out.get("grandTotals"),
                "columnNames": or_none(out.get("columnNames")),
                "nameSeparator": or_default(out.get("nameSeparator"), " - "),
                "safeNames": out.get("safeNames") is not None and bool(out.get("safeNames")),
                "emptyCells": or_none(out.get("emptyCells")),
                "emptyValue": or_default(out.get("emptyValue"), ""),
            },
        }
