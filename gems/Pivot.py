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

_JINJA = ("{{", "{%", "{#")
_IDENT = r"[A-Za-z_][A-Za-z0-9_$]*"
_PART = r'(?:"(?:[^"]|"")+"|`[^`]+`|[A-Za-z_][A-Za-z0-9_$]*)'
_PLAIN_COLUMN = re.compile(r"^\s*(" + _PART + r"(?:\." + _PART + r")*)\s*$")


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

        def no_jinja(path, text, what):
            if self._has_jinja(text):
                error(path, f"{what} can't use Jinja ({{{{, {{% or {{#}}).")

        rows = list(props.rows or [])
        row_texts = [self._text(r).strip() for r in rows]
        for i, t in enumerate(row_texts):
            if not t:
                error(f"properties.rows[{i}]", "Choose a column or remove the row.")
            elif t != ALL_COLUMNS and not _PLAIN_COLUMN.match(t) and self._alias(rows[i]) is None:
                # the macro names a plain column after itself but leaves an expression unaliased, so the warehouse
                # would name it (year(signup_date) on Databricks, YEAR(SIGNUP_DATE) on Snowflake, f0_ on BigQuery)
                error(f"properties.rows[{i}].alias", "Give this expression an output name.")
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
            seen = set()
            for j, v in enumerate(values):
                raw = self._text(v)
                if not raw.strip():
                    error(f"{path}.values[{j}]", "Write a value or remove it.")
                elif raw in seen:
                    error(f"{path}.values[{j}]", f"The value {raw} is listed twice.")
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
            for j, raw in enumerate(f.values or []):
                no_jinja(f"{path}.values[{j}]", raw, "A filter value")

        output = props.output or PivotOutput()
        if output.columnNames not in (None, "") + COLUMN_NAMES:
            error("properties.output.columnNames", "Column names must be value_calc, calc_value or Automatic.")
        if output.emptyCells not in (None, "") + EMPTY_CELLS:
            error("properties.output.emptyCells", "Empty cells must be zero or value.")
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


def _relation_text(relation) -> str:
    """One planner relation as written in the macro call; none for a port that isn't split. A helper rather than an
    `x if c else y` inside the generator, which Prophecy's gem parser can't format."""
    if relation is None or not str(relation).strip():
        return "none"
    return str(relation).strip()
