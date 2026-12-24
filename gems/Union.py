import ast
import dataclasses
import json
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit

# The dialog's atoms (PortColumnMapping with labels, PortDatasetLabel, ToggleGroup, ...) arrived in
# ComponentBuilderPython 1.8.88.dev4, the rules API in 1.8.88. On an older CBP the module still imports (so the rest
# of prophecy_basics loads); the dialog says what it needs.
_NEEDS_CBP = "The Union gem needs ComponentBuilderPython 1.8.88.dev4 or later"
try:
    from prophecy.cb.ui.uispec import (ConditionTableToolbar, PortColumnMapping, PortDatasetLabel, ResetProperty,
                                       ToggleGroup, ToggleOption)
    _HAS_DIALOG_ATOMS = True
except ImportError:  # CBP older than 1.8.88.dev4
    _HAS_DIALOG_ATOMS = False
try:
    from prophecy.cb.sql.MacroBuilderBase import InputPortRule, PropertyRule, all_of, any_of
    _HAS_RULES_API = True
except ImportError:  # older CBP
    InputPortRule = PropertyRule = all_of = any_of = None
    _HAS_RULES_API = False


# Properties. Settings are Optional and None when absent, so an absent key stays absent; the defaults of a new gem live
# in apply() / the macro (DEFAULTS below), never in the dataclass. Each nested level is its own module-level
# dataclass: PythonCompiler parses only X, X[Y] and X[Y[Z]] annotations, and the sandbox rebuilds only module-level
# dataclasses.

@dataclass(frozen=True)
class ColumnMappingRow:
    """One output column of Manually: its name and, per input port slug, the column that fills it ("" = NULL)."""
    output: Optional[str] = None
    sources: Optional[dict] = None  # {port slug: column}; `dict`, as Prophecy's property parser has no Dict[...]
    _row_id: Optional[str] = None


@dataclass(frozen=True)
class StackOrderEntry:
    """One row of the stacking order table: an input port slug."""
    port: Optional[str] = None
    _row_id: Optional[str] = None


MATCH_NAME, MATCH_POSITION, MATCH_MANUAL = "name", "position", "manual"
KEEP_ALL, KEEP_COMMON = "all", "common"
MISMATCH_WARN, MISMATCH_IGNORE, MISMATCH_ERROR = "warn", "ignore", "error"
COLUMN_MATCHES = (MATCH_NAME, MATCH_POSITION, MATCH_MANUAL)
KEEP_COLUMNS = (KEEP_ALL, KEEP_COMMON)
ON_MISMATCH = (MISMATCH_WARN, MISMATCH_IGNORE, MISMATCH_ERROR)

# A new gem's settings (what None means).
DEFAULTS = {
    "columnMatch": MATCH_NAME,
    "keepColumns": KEEP_ALL,
    "onMismatch": MISMATCH_WARN,
    "setStackOrder": False,
    "preserveDuplicates": True,
    "addSourceColumn": False,
    "sourceColumnName": "source",
    "dynamicColumns": True,
}

# Old gems this gem replaces (migrateFrom maps their properties).
V1_NATIVE = ("Union", "SFUnion", "BQUnion")
V1_UNION_BY_NAME = "prophecy_basics.UnionByName"

_JINJA = ("{{", "{%", "{#")
_BAD_NAME_CHARS = ('"', "`", "\n", "\r")

if _HAS_RULES_API:
    # Run-time columns: the output depends on what the inputs hold when the model runs. Manually never reads them.
    # dynamicColumns absent (None) is a new gem, whose default is on: "!= False" holds for it.
    _DYNAMIC = PropertyRule("dynamicColumns", "!=", False)
    _NOT_MANUAL = PropertyRule("columnMatch", "!=", MATCH_MANUAL)
    _IS_DYNAMIC_OUTPUT = all_of(_DYNAMIC, _NOT_MANUAL)
    # Every input is split into its own table so adapter.get_columns_in_relation can read it, unless the SQL needs no
    # column list on any warehouse (By position + Stop the run is SELECT * ... UNION). The rules can't see the
    # warehouse, so modes that only Databricks needs a column list for (By name, All, Warn) split everywhere.
    _MATERIALIZED = InputPortRule(
        ports="all", kind="table",
        when=all_of(_DYNAMIC, _NOT_MANUAL,
                    any_of(PropertyRule("columnMatch", "!=", MATCH_POSITION),
                           PropertyRule("onMismatch", "!=", MISMATCH_ERROR))))
else:
    _IS_DYNAMIC_OUTPUT = _MATERIALIZED = None


def _setting(value, key):
    return DEFAULTS[key] if value is None else value


def _has_jinja(text) -> bool:
    return isinstance(text, str) and any(j in text for j in _JINJA)


def _parse_port_schema(schema):
    if schema is None or (isinstance(schema, str) and not schema.strip()):
        return None
    if isinstance(schema, (dict, list)):
        return schema
    raw = str(schema)
    try:
        return json.loads(raw)
    except ValueError:
        try:
            return ast.literal_eval(raw)
        except (ValueError, SyntaxError):
            return None


def _schema_fields(schema) -> List[dict]:
    """[{"name", "dataType"}] from a port schema ({"fields": [...]}), a list of fields, or their JSON."""
    parsed = _parse_port_schema(schema)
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
        out.append({"name": str(f["name"]), "dataType": data_type if data_type is not None else ""})
    return out


def _column_names(schema) -> List[str]:
    return [f["name"] for f in _schema_fields(schema)]


def _literal(raw, default):
    """A macro argument's source text as a Python value: apply writes Python / Jinja literals; JSON is read too."""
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
        return ast.literal_eval(re.sub(r"\btrue\b", "True", re.sub(r"\bfalse\b", "False",
                                                                 re.sub(r"\bnone\b|\bnull\b", "None", text))))
    except (ValueError, SyntaxError):
        return default


def _jinja_bool(value: bool) -> str:
    return "true" if value else "false"


def _stack_slugs(entries) -> List[str]:
    out = []
    for e in entries or []:
        slug = e.port if isinstance(e, StackOrderEntry) else (e.get("port") if isinstance(e, dict) else e)
        if slug is not None and str(slug) not in out:
            out.append(str(slug))
    return out


def _effective_order(slugs: List[str], setStackOrder, stackOrder) -> List[str]:
    """The ports' slugs in stacking order: the stacking order table's (known slugs only, then any port it misses), or
    port order while "Set the stacking order" is off or the table is empty."""
    if not _setting(setStackOrder, "setStackOrder"):
        return list(slugs)
    listed = [s for s in _stack_slugs(stackOrder) if s in slugs]
    if not listed:
        return list(slugs)
    return listed + [s for s in slugs if s not in listed]


# Prophecy's gem parser can't format a comprehension or generator whose element is an `x if c else y`
# expression, so each such element is a call to one of these helpers instead (test_gem_parser_rules.py).
def _text_or_empty(value) -> str:
    if value is None:
        return ""
    return str(value)


def _schema_json(schema) -> str:
    fields = _schema_fields(schema)
    if fields:
        return json.dumps(fields)
    return ""


def _schema_text(schema) -> str:
    if isinstance(schema, str):
        return schema
    return json.dumps(schema)


def _columns_at(schemas, index) -> List[str]:
    if index < len(schemas):
        return _column_names(schemas[index])
    return []


def _relation_text(relation) -> str:
    if relation is None or not str(relation).strip():
        return "none"
    return str(relation).strip()


def _argument_text(name, value) -> str:
    """Every argument as name=value, so the call reads on its own; code to visual maps name=value arguments by name
    (and still maps bare ones by position, as calls saved before were written)."""
    return f"{name}={value}"


def _row_sources(row) -> Dict[str, str]:
    sources = row.sources if isinstance(row, ColumnMappingRow) else (row.get("sources") if isinstance(row, dict) else None)
    return {str(k): _text_or_empty(v) for k, v in dict(sources or {}).items()}


def _row_output(row) -> Optional[str]:
    return row.output if isinstance(row, ColumnMappingRow) else (row.get("output") if isinstance(row, dict) else None)


def _by_name(columns_in_order: List[List[str]], keep: str):
    """Output columns of By name: [(output name, {input index: its column})]; names match case-insensitively, the
    first input's columns come first, then new ones in first-seen order with first-seen casing."""
    outputs, seen = [], {}
    for i, cols in enumerate(columns_in_order):
        for c in cols:
            k = c.lower()
            if k not in seen:
                seen[k] = (c, {})
                outputs.append(k)
            if i not in seen[k][1]:
                seen[k][1][i] = c
    result = [(seen[k][0], seen[k][1]) for k in outputs]
    if keep == KEEP_COMMON:
        result = [r for r in result if len(r[1]) == len(columns_in_order)]
    return result


def _by_position(columns_in_order: List[List[str]], keep: str):
    """Output columns of By position: [(output name, {input index: its column})]; a position's name comes from the
    first input that has it; All pads to the widest input, Only common truncates to the narrowest."""
    widths = [len(c) for c in columns_in_order]
    if not widths:
        return []
    width = min(widths) if keep == KEEP_COMMON else max(widths)
    result = []
    for k in range(width):
        name = next(cols[k] for cols in columns_in_order if len(cols) > k)
        result.append((name, {i: cols[k] for i, cols in enumerate(columns_in_order) if len(cols) > k}))
    return result


class Union(MacroSpec):
    name: str = "Union"
    projectName: str = "prophecy_basics"
    category: str = "Join/Split"
    minNumOfInputPorts: int = 2
    # macros/Union.sql has no Trino or Redshift version, so the gem (and migrating to it) isn't offered there.
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = True

    isDynamicOutput = _IS_DYNAMIC_OUTPUT
    materializedInputPorts = _MATERIALIZED
    replaces = list(V1_NATIVE) + [V1_UNION_BY_NAME]

    @dataclass(frozen=True)
    class UnionProperties(MacroProperties):
        # derived in onChange, one entry per input port in port order
        relation_name: List[str] = field(default_factory=list)  # the relation each port reads (CTE name)
        labels: List[str] = field(default_factory=list)  # the upstream gem's label (the source column's value)
        schemas: List[str] = field(default_factory=list)  # each port's columns, JSON [{"name", "dataType"}]
        slugs: List[str] = field(default_factory=list)  # each port's slug
        # settings
        columnMatch: Optional[str] = None  # name | position | manual
        keepColumns: Optional[str] = None  # all | common
        onMismatch: Optional[str] = None  # warn | ignore | error
        columnMapping: Optional[List[ColumnMappingRow]] = None
        stackOrder: Optional[List[StackOrderEntry]] = None  # [] = port order
        setStackOrder: Optional[bool] = None
        preserveDuplicates: Optional[bool] = None
        addSourceColumn: Optional[bool] = None
        sourceColumnName: Optional[str] = None
        dynamicColumns: Optional[bool] = None  # read the columns when the model runs
        _inputRelations: List[Optional[str]] = field(default_factory=list)  # set by Prophecy's planner only; apply() writes input_relations=

    # ------------------------------------------------------------------------------------------ dialog

    def dialog(self) -> Dialog:
        if not _HAS_DIALOG_ATOMS:
            raise RuntimeError(_NEEDS_CBP + " (PortDatasetLabel and the typed dialog atoms).")

        def title(text, level, weight, tone=None):
            element = TitleElement(text).setLevel(level).setWeight(weight).withCompact()
            return element if tone is None else element.withTone(tone)

        # Every control shows the new gem's setting (DEFAULTS) while its property is still None; nothing is written
        # into the properties until the user changes it.
        # A segmented control (ui-v3 ToggleGroups); each option's description shows as its tooltip.
        # showSelectedDescription: the picked option's description shows under the control as well
        def toggle_group(text, prop, options, show_selected_description=True):
            return ToggleGroup(text, prop, [ToggleOption(l, v, description=d) for l, v, d in options],
                               defaultValue=DEFAULTS[prop], showSelectedDescription=show_selected_description)

        def switch(label, prop, **options):
            return Switch(label, prop, defaultValue=DEFAULTS[prop], **options)

        # Gaps are theme space variables: the gem panel rewrites rem and px gaps to smaller values.
        def space(n):
            return f"var(--var-spaces-x{n})"

        # Side by side on a wide panel, one per line under 900px
        def fluid(element):
            return StackLayout(gap="0", style={"flex": "0 1 calc((900px - 100%) * 999)", "minWidth": "fit-content",
                                               "maxWidth": "100%"}).addElement(element)

        # The input columns are headed by the upstream gem's label (labels), not the port slug. A Union-only component,
        # so its kind has no Atoms. prefix (that marks reusable base atoms).
        mapping = PortColumnMapping(columnMapping="columnMapping", stackOrder="stackOrder", ports="component.ports.inputs",
                                    title="Column mapping",
                                    hint="One row per output column. Leave an input empty to fill it with NULL.",
                                    labels="labels")

        column_match = PropExpr("component.properties.columnMatch")
        choices = (StackLayout(gap=space(16), direction="horizontal", alignY="start", style={"flexWrap": "wrap"})
                   .addElement(fluid(toggle_group("Match columns", "columnMatch", [
                       ("By name", MATCH_NAME, "Columns with the same name go together."),
                       ("By position", MATCH_POSITION,
                        "The 1st columns go together, then the 2nd, and so on. Names come from the first input."),
                       ("Manually", MATCH_MANUAL, "Choose which column of each input fills each output column.")])))
                   # The mapping table's 8px bottom padding adds to the row's 16px gap: 24px below the table.
                   .addElement(Condition().ifEqual(column_match, StringExpr(MATCH_MANUAL))
                               .then(StackLayout(gap="0", width="100%", style={"paddingBottom": space(8)})
                                     .addElement(mapping))
                               .otherwise(fluid(toggle_group("Columns to keep", "keepColumns", [
                                   ("All columns", KEEP_ALL,
                                    "A column missing from an input is left empty for its rows."),
                                   ("Only columns in every input", KEEP_COMMON,
                                    "Columns that some input lacks are dropped.")]))))
                   .addElement(fluid(toggle_group("If the inputs have different columns", "onMismatch", [
                       ("Warn and continue", MISMATCH_WARN,
                        "The run continues and a warning lists the columns that are missing somewhere."),
                       ("Continue quietly", MISMATCH_IGNORE, "The run continues without a warning."),
                       ("Stop the run", MISMATCH_ERROR, "The run stops with an error listing the missing columns.")],
                       show_selected_description=False))))
        # 12px under the heading; 16px between the form fields under it (the choices and the switch).
        lineup = (StackLayout(gap=space(12))
                  .addElement(title("Line up columns", "sm", "semiBold"))
                  .addElement(StackLayout(gap=space(16))
                              .addElement(choices)
                              .addElement(Condition().ifNotEqual(column_match, StringExpr(MATCH_MANUAL))
                                          .then(switch("Include new input columns", "dynamicColumns",
                                                       hint="When on, input columns are checked each time the "
                                                            "pipeline runs, so columns added upstream are included "
                                                            "automatically. When off, only the columns shown in the "
                                                            "input ports are used.",
                                                       hintStyle="icon")))))

        # A fixed list of rows (no add-row button, no empty last row: appendNewRow False keeps the row list as it
        # is). Each row shows as "upstream gem label (in0)"; the entry stays {port}.
        order_table = CodeTable(
            "", customColumns=[Column("Dataset", "port", PortDatasetLabel("record.port", "component.ports.inputs"))],
            appendNewRow=False, placeholderRows=0, newRowLabelText="Input", newDesign=True, rowActions=[],
            allowAddRow=False, tableToolbar=ConditionTableToolbar("input")).bindProperty("stackOrder")
        stacking = (StackLayout(gap=space(8))
                    .addElement(StackLayout(gap=space(6), direction="horizontal", alignY="baseline")
                                .addElement(title("Stacking order", "xs", "semiBold", "var(--var-colors-gray700)"))
                                .addElement(title("Select a row and move it up or down.", "xs", "normal",
                                                  "var(--var-colors-gray500)")))
                    .addElement(order_table))

        # Each branch builds its own controls, so no element appears twice in the spec
        order_help = "Otherwise rows are stacked top port first."
        reset_order = [ResetProperty("stackOrder", [])]

        def dedupe():
            return switch("Remove duplicate rows", "preserveDuplicates", inverted=True,
                          hint="Keeps the first of any rows that are identical in every column.", hintStyle="icon")

        def source():
            return switch("Add a column naming the source", "addSourceColumn",
                          hint="Shows which input each row came from.", hintStyle="icon")

        def source_name():
            return (Condition().ifEqual(PropExpr("component.properties.addSourceColumn"), BooleanExpr(True))
                    .then(StackLayout(gap="0", width="200px")
                          .addElement(TextBox("Source column name", "sourceColumnName", placeholder="source")
                                      .withDefaultValue(DEFAULTS["sourceColumnName"]))))

        order_on = (StackLayout(gap=space(12))
                    .addElement(switch("Set the stacking order", "setStackOrder", helpText=order_help,
                                       resetProperties=reset_order))
                    .addElement(stacking)
                    .addElement(ColumnsLayout(gap=space(12)).addColumn(dedupe(), "1fr").addColumn(source(), "1fr"))
                    .addElement(source_name()))
        def order_off():
            return (ColumnsLayout(gap=space(12))
                    .addColumn(StackLayout(gap=space(12))
                               .addElement(switch("Set the stacking order", "setStackOrder", hint=order_help,
                                                  hintStyle="icon", resetProperties=reset_order))
                               .addElement(source())
                               .addElement(source_name()), "1fr")
                    .addColumn(dedupe(), "1fr"))

        # Switching the order on empties stackOrder, and onChange fills it from the ports a round trip later; until the
        # first entry exists the switched-off layout stays, so the stacking table never mounts empty.
        rows = (StackLayout(gap=space(16))
                .addElement(title("Rows", "sm", "semiBold"))
                .addElement(Condition().ifEqual(PropExpr("component.properties.setStackOrder"), BooleanExpr(True))
                            .then(Condition().ifExists(PropExpr("component.properties.stackOrder.0"))
                                  .then(order_on).otherwise(order_off()))
                            .otherwise(order_off())))

        return Dialog("Union").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(minInputPorts=2, allowInputAddOrDelete=True, allowInputRename=True), "content")
            .addColumn(StackLayout(gap=space(24)).addElement(lineup).addElement(rows), "5fr")
        )

    # ------------------------------------------------------------------------------------------ helpers

    @staticmethod
    def _labels(component: Component, context: SqlContext) -> List[str]:
        """The upstream gem's label per input port (the port's slug when nothing is connected)."""
        labels = []
        for port in component.ports.inputs:
            label = ""
            for connection in context.graph.connections:
                if connection.targetPort == port.id:
                    node = context.graph.nodes.get(connection.source)
                    if node is not None and node.label is not None:
                        label = node.label
            labels.append(label or port.slug or "")
        return labels

    @staticmethod
    def _port_schemas(component: Component) -> List[str]:
        return [_schema_json(p.schema) for p in component.ports.inputs]

    @staticmethod
    def _columns_by_slug(props) -> Dict[str, List[str]]:
        slugs = list(props.slugs or [])
        schemas = list(props.schemas or [])
        return {s: _columns_at(schemas, i) for i, s in enumerate(slugs)}

    @staticmethod
    def _rename_slugs(props, renames: Dict[str, str]):
        """props with every slug key renamed (stacking order rows, column mapping sources)."""
        renames = {o: n for o, n in renames.items() if o != n}
        if not renames:
            return props
        stack = props.stackOrder
        if stack is not None:
            stack = [dataclasses.replace(e, port=renames.get(e.port, e.port)) for e in stack]
        mapping = props.columnMapping
        if mapping is not None:
            mapping = [dataclasses.replace(r, sources={renames.get(k, k): v for k, v in _row_sources(r).items()})
                       for r in mapping]
        return dataclasses.replace(props, stackOrder=stack, columnMapping=mapping)

    @staticmethod
    def _seed_mapping(props, by_position: bool) -> List[ColumnMappingRow]:
        """Manually's first rows: the By name (or, leaving By position, the By position) result, inputs in stacking
        order."""
        columns = Union._columns_by_slug(props)
        order = _effective_order(list(props.slugs or []), props.setStackOrder, props.stackOrder)
        keep = _setting(props.keepColumns, "keepColumns")
        in_order = [columns.get(s, []) for s in order]
        lined_up = _by_position(in_order, keep) if by_position else _by_name(in_order, keep)
        return [ColumnMappingRow(output=name, sources={s: sources.get(i, "") for i, s in enumerate(order)})
                for name, sources in lined_up]

    @staticmethod
    def _sync_ports(props, columns_before: Optional[Dict[str, List[str]]] = None) -> "Union.UnionProperties":
        """Keeps the stacking order and the mapping in step with the ports: known slugs kept, new ports appended,
        deleted ones dropped. In Manually, an input that is new to the mapping, or whose columns just became known
        (a source connected to a new port) while all its cells are still empty, is filled by name: each output
        column takes the input's column of the same name (case-insensitively), otherwise stays empty (NULL).
        columns_before: each slug's columns before this change (None: unknown, nothing is refilled)."""
        slugs = list(props.slugs or [])
        stack = props.stackOrder
        if _setting(props.setStackOrder, "setStackOrder"):
            kept = [s for s in _stack_slugs(stack) if s in slugs]
            wanted = kept + [s for s in slugs if s not in kept]
            if _stack_slugs(stack) != wanted:
                by_slug = {e.port: e for e in (stack or [])}
                stack = [by_slug.get(s) or StackOrderEntry(port=s) for s in wanted]
        mapping = props.columnMapping
        if mapping and _setting(props.columnMatch, "columnMatch") == MATCH_MANUAL:
            columns = Union._columns_by_slug(props)
            fill = {}  # slug -> {lower-case column name: column}
            for s in slugs:
                cols = columns.get(s) or []
                if not cols:
                    continue
                new_input = all(s not in _row_sources(r) for r in mapping)
                just_known = (columns_before is not None and not columns_before.get(s)
                              and not any(_row_sources(r).get(s) for r in mapping))
                if new_input or just_known:
                    by_lower = {}
                    for c in cols:
                        by_lower.setdefault(c.lower(), c)
                    fill[s] = by_lower
            synced = []
            for r in mapping:
                sources = _row_sources(r)
                out = (_row_output(r) or "").strip().lower()
                new_sources = {}
                for s in slugs:
                    new_sources[s] = fill[s].get(out, "") if s in fill else sources.get(s, "")
                synced.append(r if new_sources == sources else dataclasses.replace(r, sources=new_sources))
            mapping = synced
        return dataclasses.replace(props, stackOrder=stack, columnMapping=mapping)

    # ------------------------------------------------------------------------------------------ onChange

    def _derived(self, props, component: Component, context: SqlContext):
        return dataclasses.replace(
            props,
            relation_name=self.get_relation_names(component, context),
            labels=self._labels(component, context),
            schemas=self._port_schemas(component),
            slugs=[p.slug for p in component.ports.inputs],
        )

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        props = newState.properties
        # a port renamed in this edit: rename its slug wherever the settings use it
        old_slugs = {p.id: p.slug for p in (oldState.ports.inputs if oldState is not None else [])}
        renames = {old_slugs[p.id]: p.slug for p in newState.ports.inputs if p.id in old_slugs}
        props = self._rename_slugs(props, renames)
        # each input's columns before this edit (the ports of oldState), to see a newly connected input
        columns_before = None
        if oldState is not None:
            columns_before = {renames.get(p.slug, p.slug): _column_names(_schema_json(p.schema))
                              for p in oldState.ports.inputs}
        props = self._derived(props, newState, context)

        # "Set the stacking order" just turned on: every input, in port order
        if _setting(props.setStackOrder, "setStackOrder") and not _stack_slugs(props.stackOrder):
            props = dataclasses.replace(props, stackOrder=[StackOrderEntry(port=s) for s in props.slugs])

        # switching to Manually: seed the mapping from what the gem did until now
        old_match = _setting(oldState.properties.columnMatch, "columnMatch") if oldState is not None else None
        new_match = _setting(props.columnMatch, "columnMatch")
        if new_match == MATCH_MANUAL and old_match != MATCH_MANUAL and not props.columnMapping:
            props = dataclasses.replace(props, columnMapping=self._seed_mapping(props, old_match == MATCH_POSITION))

        props = self._sync_ports(props, columns_before)
        return self._with_port_hints(newState.bindProperties(props))

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        props = component.properties
        old = list(props.slugs or [])
        new = [p.slug for p in component.ports.inputs]
        renames = dict(zip(old, new)) if len(old) == len(new) else {}
        props = self._rename_slugs(props, renames)
        columns_before = {renames.get(s, s): c for s, c in self._columns_by_slug(props).items()}
        props = self._sync_ports(self._derived(props, component, context), columns_before)
        return self._with_port_hints(component.bindProperties(props))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from. Hints are display only: on a
        # CBP without these fields or icons, keep the component as it is.
        try:
            props = component.properties
            order = _effective_order(list(props.slugs or []), props.setStackOrder, props.stackOrder)
            relation_of = dict(zip(props.slugs or [], props.relation_name or []))
            aliases = [relation_of.get(s, s) for s in order]
            how = {MATCH_NAME: "by column name", MATCH_POSITION: "by column position",
                   MATCH_MANUAL: "with mapped columns"}.get(_setting(props.columnMatch, "columnMatch"), "")
            description = f"Union {how} of {self._names(aliases)}".replace("  ", " ")
            outputs = [dataclasses.replace(port, description=description, icon=PortIconEnum.FullOuterJoin,
                                           incomingAliases=list(aliases))
                       for port in component.ports.outputs]
            return component.bindPorts(dataclasses.replace(component.ports, outputs=outputs))
        except (AttributeError, NameError, TypeError):
            return component

    @staticmethod
    def _names(items) -> str:
        # "a, b, c +2 more"
        items = [str(i) for i in (items or []) if str(i).strip()]
        return ", ".join(items[:3]) + (f" +{len(items) - 3} more" if len(items) > 3 else "")

    # ------------------------------------------------------------------------------------------ validate

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(Union, self).validate(context, component)
        props = component.properties

        def error(path, message):
            diagnostics.append(Diagnostic(path, message, SeverityLevelEnum.Error))

        def warning(path, message):
            diagnostics.append(Diagnostic(path, message, SeverityLevelEnum.Warning))

        if len(component.ports.inputs) < 2:
            error("ports.inputs", "Connect at least two inputs.")

        match = _setting(props.columnMatch, "columnMatch")
        keep = _setting(props.keepColumns, "keepColumns")
        on_mismatch = _setting(props.onMismatch, "onMismatch")
        if match not in COLUMN_MATCHES:
            error("properties.columnMatch", "Match columns must be By name, By position or Manually.")
        if keep not in KEEP_COLUMNS:
            error("properties.keepColumns", "Columns to keep must be All columns or Only columns in every input.")
        if on_mismatch not in ON_MISMATCH:
            error("properties.onMismatch", "Choose what happens when the inputs have different columns.")

        for i, text in enumerate(list(props.labels or []) + list(props.relation_name or [])):
            if _has_jinja(text):
                error("ports.inputs", f"The input {text} has a name with Jinja ({{{{, {{% or {{#}}); rename it.")
                break

        order = _effective_order(list(props.slugs or []), props.setStackOrder, props.stackOrder)
        columns = self._columns_by_slug(props)
        labels = dict(zip(props.slugs or [], props.labels or []))
        known = [s for s in order if columns.get(s)]

        # source column
        if _setting(props.addSourceColumn, "addSourceColumn"):
            source = props.sourceColumnName if props.sourceColumnName is not None else DEFAULTS["sourceColumnName"]
            if not source.strip():
                error("properties.sourceColumnName", "Enter a name for the source column.")
            elif _has_jinja(source) or any(c in source for c in _BAD_NAME_CHARS):
                error("properties.sourceColumnName",
                      "The source column name can't contain quotes, backticks, line breaks or Jinja.")
            else:
                if match == MATCH_MANUAL:
                    taken = [_row_output(r) or "" for r in props.columnMapping or []]
                else:
                    taken = [c for s in order for c in columns.get(s, [])]
                if source.strip().lower() in [t.lower() for t in taken]:
                    error("properties.sourceColumnName",
                          f"An input already has a column named {source}; choose another name for the source column.")

        # Manually
        if match == MATCH_MANUAL:
            rows = list(props.columnMapping or [])
            if not rows:
                error("properties.columnMapping", "Add at least one output column.")
            seen = set()
            for i, r in enumerate(rows):
                out = (_row_output(r) or "").strip()
                if not out:
                    error(f"properties.columnMapping[{i}].output", "Name the output column.")
                    continue
                if _has_jinja(out) or any(c in out for c in _BAD_NAME_CHARS):
                    error(f"properties.columnMapping[{i}].output",
                          "An output column name can't contain quotes, backticks, line breaks or Jinja.")
                if out.lower() in seen:
                    error(f"properties.columnMapping[{i}].output", f"The output column {out} is listed twice.")
                seen.add(out.lower())
                for slug, column in _row_sources(r).items():
                    if _has_jinja(column):
                        error(f"properties.columnMapping[{i}].sources", "A column name can't contain Jinja.")
                    elif column and columns.get(slug) and column not in columns[slug]:
                        error(f"properties.columnMapping[{i}].sources",
                              f"The input {labels.get(slug, slug)} has no column {column}.")
            # an input with columns but nothing mapped: every row of it comes out NULL in every column
            unmapped = [s for s in order if columns.get(s) and rows and not any(_row_sources(r).get(s) for r in rows)]
            if unmapped:
                names = ", ".join(labels.get(s, s) for s in unmapped)
                many = len(unmapped) > 1
                subject = f"The inputs {names} have" if many else f"The input {names} has"
                its = "their" if many else "its"
                warning("properties.columnMapping", f"{subject} no columns mapped, so {its} rows are all NULL. "
                                                    f"Pick {its} columns in the mapping, or use Reset by name.")
            return diagnostics

        # By name / By position: the columns each input misses
        if on_mismatch in (MISMATCH_WARN, MISMATCH_ERROR) and len(known) >= 2:
            in_order = [columns[s] for s in known]
            missing = []
            if match == MATCH_POSITION:
                width = max(len(c) for c in in_order)
                for s, cols in zip(known, in_order):
                    if len(cols) < width:
                        missing.append(f"{labels.get(s, s)} has {len(cols)} of {width} columns")
            else:
                lined_up = _by_name(in_order, KEEP_ALL)
                for i, s in enumerate(known):
                    lacks = [name for name, sources in lined_up if i not in sources]
                    if lacks:
                        missing.append(f"{labels.get(s, s)} is missing {', '.join(lacks)}")
            if missing and on_mismatch == MISMATCH_ERROR:
                # "Stop the run": say so here, naming the inputs, rather than leave only the warehouse's own error
                # (a positional UNION of inputs of different widths). Port schemas can be out of date when the
                # columns are read at run time, so that case is a warning.
                stop = f"The inputs have different columns ({'; '.join(missing)}), so the run stops. To run anyway, " \
                       f"choose Warn and continue or Continue quietly."
                dynamic = _setting(props.dynamicColumns, "dynamicColumns") is not False
                if dynamic:
                    warning("ports.inputs", stop)
                else:
                    error("ports.inputs", stop)
            elif missing:
                then = "are dropped" if keep == KEEP_COMMON else "are left empty"
                warning("ports.inputs", f"The inputs have different columns ({'; '.join(missing)}). "
                                        f"Missing columns {then}.")

        # names that differ only in case: Snowflake keeps quoted names apart when it unions by name
        if match == MATCH_NAME and len(known) >= 2:
            spellings = {}
            for s in known:
                for c in columns[s]:
                    spellings.setdefault(c.lower(), [])
                    if c not in spellings[c.lower()]:
                        spellings[c.lower()].append(c)
            clashes = [" / ".join(v) for v in spellings.values() if len(v) > 1]
            if clashes:
                warning("ports.inputs", f"Some columns differ only in case ({', '.join(clashes)}). They are matched "
                                        f"as one column; on Snowflake, quoted names that differ in case stay apart.")
        return diagnostics

    # ------------------------------------------------------------------------------------------ code

    @staticmethod
    def _mapping_plain(props) -> List[dict]:
        return [{"output": _row_output(r) or "", "sources": _row_sources(r)} for r in props.columnMapping or []]

    @staticmethod
    def _input_relations_arg(relations) -> str:
        """The planner's relations, one per input port: each a Jinja expression (ref('m'), source('s','t')) written
        unquoted, so dbt renders it and sees the dependency; none for a port that isn't split."""
        return "[" + ", ".join(_relation_text(r) for r in (relations or [])) + "]"

    def _arguments(self, props) -> List[tuple]:
        match = _setting(props.columnMatch, "columnMatch")
        add_source = _setting(props.addSourceColumn, "addSourceColumn")
        source = props.sourceColumnName if props.sourceColumnName is not None else DEFAULTS["sourceColumnName"]
        stack = _stack_slugs(props.stackOrder) if _setting(props.setStackOrder, "setStackOrder") else []
        return [
            ("relation_name", str(list(props.relation_name or []))),
            ("labels", str(list(props.labels or []))),
            ("schemas", str(list(props.schemas or []))),
            ("slugs", str(list(props.slugs or []))),
            ("columnMatch", repr(match)),
            ("keepColumns", repr(_setting(props.keepColumns, "keepColumns"))),
            ("onMismatch", repr(_setting(props.onMismatch, "onMismatch"))),
            ("columnMapping", str(self._mapping_plain(props)) if match == MATCH_MANUAL else "[]"),
            ("stackOrder", str(stack)),
            ("preserveDuplicates", _jinja_bool(_setting(props.preserveDuplicates, "preserveDuplicates"))),
            ("sourceColumnName", repr(source if add_source else "")),
            ("dynamicColumns", _jinja_bool(_setting(props.dynamicColumns, "dynamicColumns"))),
        ] + (
            # the planner's split inputs, as the last argument and a keyword the unplanner can find; left out when
            # nothing is split
            [("input_relations", self._input_relations_arg(props._inputRelations))] if props._inputRelations else []
        )

    def apply(self, props: UnionProperties) -> str:
        arguments = ", ".join(_argument_text(name, value) for name, value in self._arguments(props))
        return f"{{{{ {self.projectName}.{self.name}({arguments}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        p = self.convertToParameterMap(properties.parameters)

        def text(name):
            v = _literal(p.get(name), None)
            return None if v is None else str(v)

        def flag(name):
            v = _literal(p.get(name), None)
            return None if v is None else bool(v)

        stack = [str(s) for s in (_literal(p.get("stackOrder"), []) or [])]
        mapping = [ColumnMappingRow(output=r.get("output"), sources=_row_sources(r))
                   for r in (_literal(p.get("columnMapping"), []) or []) if isinstance(r, dict)]
        source = _literal(p.get("sourceColumnName"), None)
        return Union.UnionProperties(
            relation_name=[str(r) for r in (_literal(p.get("relation_name"), []) or [])],
            labels=[str(r) for r in (_literal(p.get("labels"), []) or [])],
            schemas=[_schema_text(s) for s in (_literal(p.get("schemas"), []) or [])],
            slugs=[str(s) for s in (_literal(p.get("slugs"), []) or [])],
            columnMatch=text("columnMatch"),
            keepColumns=text("keepColumns"),
            onMismatch=text("onMismatch"),
            columnMapping=mapping or None,
            stackOrder=[StackOrderEntry(port=s) for s in stack] or None,
            setStackOrder=bool(stack),
            preserveDuplicates=flag("preserveDuplicates"),
            addSourceColumn=None if source is None else bool(str(source)),
            sourceColumnName=str(source) if source else None,
            dynamicColumns=flag("dynamicColumns"),
            # the planner's relations belong to one build; a reopened gem starts without them
            _inputRelations=[],
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[MacroParameter(name, value) for name, value in self._arguments(properties)],
        )

    # ------------------------------------------------------------------------------------------ replacing old gems

    def migrateFrom(self, component: str, properties: dict, inputFields: list) -> dict:
        """An old gem (one of `replaces`) as version 1 properties giving the same rows and columns; raises
        MigrationRefused when it can't be converted without changing what it computes."""
        plain = properties if isinstance(properties, dict) else {}
        if component in V1_NATIVE:
            props = _from_native_union(plain)
        elif component == V1_UNION_BY_NAME:
            props = _from_union_by_name(plain)
        else:
            raise MigrationRefused("notSupported", f"A {component} gem can't be upgraded to Union.", [])
        return {"properties": props, "gemVersion": 1}

    # ------------------------------------------------------------------------------------------ PySpark

    def applyPython(self, spark: SparkSession, in0: DataFrame, in1: DataFrame, *inDFs: DataFrame) -> DataFrame:
        props = self.props
        frames = [in0, in1] + list(inDFs)
        slugs = list(props.slugs or [])
        slugs = slugs + [f"in{i}" for i in range(len(slugs), len(frames))]
        labels = list(props.labels or [])
        labels = labels + slugs[len(labels):]
        order = _effective_order(slugs[:len(frames)], props.setStackOrder, props.stackOrder)
        index_of = {s: i for i, s in enumerate(slugs)}
        picked = [index_of[s] for s in order if s in index_of and index_of[s] < len(frames)
                  and frames[index_of[s]] is not None]
        dfs = [frames[i] for i in picked]
        match = _setting(props.columnMatch, "columnMatch")
        keep = _setting(props.keepColumns, "keepColumns")
        on_mismatch = _setting(props.onMismatch, "onMismatch")
        add_source = _setting(props.addSourceColumn, "addSourceColumn")
        source = props.sourceColumnName if props.sourceColumnName is not None else DEFAULTS["sourceColumnName"]

        if match == MATCH_MANUAL:
            rows = self._mapping_plain(props)
            projections = []
            for i, df in zip(picked, dfs):
                projections.append([(col(f"`{r['sources'].get(slugs[i], '')}`") if r["sources"].get(slugs[i], "")
                                     else lit(None)).alias(r["output"]) for r in rows])
        else:
            in_order = [list(df.columns) for df in dfs]
            lined_up = _by_position(in_order, keep) if match == MATCH_POSITION else _by_name(in_order, keep)
            if on_mismatch == MISMATCH_ERROR:
                lacking = [] if match == MATCH_POSITION else \
                    [(labels[i], [n for n, s in _by_name(in_order, KEEP_ALL) if k not in s])
                     for k, i in enumerate(picked)]
                lacking = [(l, m) for l, m in lacking if m]
                widths = {len(c) for c in in_order}
                if lacking or (match == MATCH_POSITION and len(widths) > 1):
                    detail = "; ".join(f"input '{l}' is missing {', '.join(m)}" for l, m in lacking) or \
                        "the inputs have different numbers of columns"
                    raise Exception(f"Union: {detail}")
            projections = []
            for k, df in enumerate(dfs):
                projections.append([(col(f"`{sources[k]}`") if k in sources else lit(None)).alias(name)
                                    for name, sources in lined_up])

        result = None
        for k, (i, df) in enumerate(zip(picked, dfs)):
            columns = list(projections[k])
            if add_source:
                columns.append(lit(labels[i]).alias(source))
            branch = df.select(*columns)
            result = branch if result is None else result.unionAll(branch)
        if not _setting(props.preserveDuplicates, "preserveDuplicates"):
            result = result.distinct()
        return result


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


def _from_native_union(plain: dict) -> dict:
    """By position, all columns, stop the run on a mismatch, the old duplicate setting; onChange fills the ports."""
    raw = plain.get("operationType")
    operation = (str(raw) if raw else "union").strip().lower()
    refused = []
    if operation != "union":
        refused.append("operationType")
    if plain.get("useMinus") is True:
        refused.append("useMinus")
    if refused:
        what = {"intersect": "an Intersect", "except": "an Except"}.get(operation, f"a {operation}")
        reason = f"This gem is {what}; the new Union only stacks rows." if operation != "union" else \
            "This gem writes MINUS, which the new Union doesn't support."
        raise MigrationRefused("unsupportedSetting", reason, refused)
    aliases = plain.get("inputAliases")
    slugs = [str(s) for s in aliases] if isinstance(aliases, list) else []
    return {
        "relation_name": list(slugs), "labels": [], "schemas": [""] * len(slugs), "slugs": slugs,
        "columnMatch": MATCH_POSITION, "keepColumns": KEEP_ALL, "onMismatch": MISMATCH_ERROR, "setStackOrder": False,
        "preserveDuplicates": bool(plain.get("preserveDuplicates")), "addSourceColumn": False,
        "dynamicColumns": False,
    }


def _from_union_by_name(plain: dict) -> dict:
    """By name, all columns, duplicates kept (it wrote UNION ALL); missing columns ignored or stop the run."""
    ops = str(plain.get("missingColumnOps") or "allowMissingColumns").strip("'\"")
    if ops not in ("allowMissingColumns", "nameBasedUnionOperation"):
        raise MigrationRefused("unsupportedSetting", f"This UnionByName has an unknown setting ({ops}).",
                               ["missingColumnOps"])
    relations = [str(r) for r in (plain.get("relation_name") or [])]
    schemas = [str(s) for s in (plain.get("schemas") or [])]
    return {
        "relation_name": relations, "schemas": schemas,
        "slugs": [f"in{i}" for i in range(max(len(relations), len(schemas)))],
        "columnMatch": MATCH_NAME, "keepColumns": KEEP_ALL,
        "onMismatch": MISMATCH_IGNORE if ops == "allowMissingColumns" else MISMATCH_ERROR,
        "setStackOrder": False, "preserveDuplicates": True, "addSourceColumn": False, "dynamicColumns": False,
    }
