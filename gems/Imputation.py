import ast
import dataclasses
import json

import re
from jinja2 import Environment, nodes
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *

NUMERIC_TYPES = frozenset({"byte", "short", "integer", "int", "long", "bigint", "smallint", "tinyint",
                           "float", "double", "real", "decimal", "numeric", "number"})
TEXT_TYPES = frozenset({"string", "varchar", "char", "text"})


def _base_type(data_type: str) -> str:
    return data_type.lower().split("(")[0].strip()


class Imputation(MacroSpec):
    name: str = "Imputation"
    projectName: str = "prophecy_basics"
    category: str = "Prepare"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        # ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = True

    @dataclass(frozen=True)
    class ImputationProperties(MacroProperties):
        schema: str = ""
        relation_name: List[str] = field(default_factory=list)
        columnNames: List[str] = field(default_factory=list)
        replaceIncomingType: str = "null_val"
        incomingUserValue: str = ""
        replaceWithType: str = "average"
        replaceWithUserValue: str = ""
        includeImputedIndicator: bool = False
        outputImputedAsSeparateField: bool = False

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

    def dialog(self) -> Dialog:
        fieldsToImpute = (
            SchemaColumnsDropdown("Fields to impute", appearance="minimal")
            .withMultipleSelection()
            .bindSchema("component.ports.inputs[0].schema")
            .bindProperty("columnNames")
        )

        incomingSelect = (
            SelectBox("Incoming value to replace")
            .addOption("Null", "null_val")
            .addOption("User specified value", "user")
            .bindProperty("replaceIncomingType")
        )

        incomingTextBox = (
            TextBox("Value to replace", placeholder="e.g. 0")
            .bindProperty("incomingUserValue")
        )

        replaceWithSelect = (
            SelectBox("Replace with value")
            .addOption("Average", "average")
            .addOption("Median", "median")
            .addOption("Mode", "mode")
            .addOption("User specified value", "user")
            .bindProperty("replaceWithType")
        )

        replaceWithTextBox = (
            TextBox("Replacement value", placeholder="e.g. 0")
            .bindProperty("replaceWithUserValue")
        )

        return Dialog("Imputation").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height="100%")
                .addElement(fieldsToImpute)
                .addElement(incomingSelect)
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.replaceIncomingType"),
                        StringExpr("user"),
                    )
                    .then(incomingTextBox)
                )
                .addElement(replaceWithSelect)
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.replaceWithType"),
                        StringExpr("user"),
                    )
                    .then(replaceWithTextBox)
                )
                .addElement(
                    Checkbox("Include imputed value indicator field")
                    .bindProperty("includeImputedIndicator")
                )
                .addElement(
                    Checkbox("Output imputed values as a separate field")
                    .bindProperty("outputImputedAsSeparateField")
                )
            )
        )

    @staticmethod
    def _schema_columns(schema) -> dict:
        try:
            data = json.loads(schema) if schema else []
        except Exception:
            return {}
        fields = data if isinstance(data, list) else data.get("fields", []) if isinstance(data, dict) else []
        return {f["name"].lower(): (f["name"], str(f.get("dataType", ""))) for f in fields if isinstance(f, dict) and f.get("name")}

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(Imputation, self).validate(context, component)
        props = component.properties

        if props.replaceIncomingType == "user" and (props.incomingUserValue is None or str(props.incomingUserValue).strip() == ""):
            diagnostics.append(
                Diagnostic(
                    "component.properties.incomingUserValue",
                    "Please enter a value to replace when using User specified value.",
                    SeverityLevelEnum.Error,
                )
            )

        if props.replaceWithType == "user" and (props.replaceWithUserValue is None or str(props.replaceWithUserValue).strip() == ""):
            diagnostics.append(
                Diagnostic(
                    "component.properties.replaceWithUserValue",
                    "Please enter a replacement value when using User specified value.",
                    SeverityLevelEnum.Error,
                )
            )

        selected = list(props.columnNames or [])
        columns = self._schema_columns(props.schema)
        if selected and not columns:
            diagnostics.append(Diagnostic(
                "component.properties.columnNames",
                "Connect an input with known columns before choosing fields to impute.",
                SeverityLevelEnum.Error,
            ))
        elif selected:
            missing = [c for c in selected if c.lower() not in columns]
            if missing:
                diagnostics.append(Diagnostic(
                    "component.properties.columnNames",
                    f"Selected columns not found in the input: {', '.join(missing)}. "
                    "Remove them or reconnect the input that has them.",
                    SeverityLevelEnum.Error,
                ))
            found = [columns[c.lower()] for c in selected if c.lower() in columns]
            for enabled, suffix, option, hint in (
                (props.outputImputedAsSeparateField, "_ImputedValue", "outputImputedAsSeparateField", "the separate imputed field"),
                (props.includeImputedIndicator, "_Indicator", "includeImputedIndicator", "the indicator column"),
            ):
                if not enabled:
                    continue
                clashes = [columns[(name + suffix).lower()][0] for name, _ in found if (name + suffix).lower() in columns]
                if clashes:
                    diagnostics.append(Diagnostic(
                        f"component.properties.{option}",
                        f"The input already has {'a column' if len(clashes) == 1 else 'columns'} named {', '.join(clashes)}, "
                        f"which clash with {hint}. Rename the input column or turn this option off.",
                        SeverityLevelEnum.Error,
                    ))

            text_selected = any(_base_type(dtype) in TEXT_TYPES for _, dtype in found)
            for active, prop, value in (
                (props.replaceIncomingType == "user", "incomingUserValue", props.incomingUserValue),
                (props.replaceWithType == "user", "replaceWithUserValue", props.replaceWithUserValue),
            ):
                text = str(value or "").strip()
                if active and text_selected and text and not text.startswith("'"):
                    diagnostics.append(Diagnostic(
                        f"component.properties.{prop}",
                        "Text values need single quotes, for example 'N/A'.",
                        SeverityLevelEnum.Warning,
                    ))

            if props.replaceWithType in ("average", "median"):
                non_numeric = [n for n, dtype in found if _base_type(dtype) not in NUMERIC_TYPES]
                if non_numeric:
                    diagnostics.append(Diagnostic(
                        "component.properties.replaceWithType",
                        f"Average and median only work on numeric columns. Not numeric: {', '.join(non_numeric)}. "
                        "Choose Mode or User specified value instead.",
                        SeverityLevelEnum.Warning,
                    ))

        return diagnostics

    def onChange(
        self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        try:
            _raw = newState.ports.inputs[0].schema
            schema = json.loads(_raw) if isinstance(_raw, str) else (_raw or {})
        except Exception:
            schema = {"fields": []}
        fields_array = [
            {"name": f.get("name"), "dataType": f.get("dataType", {}).get("type", "string")}
            for f in schema.get("fields", [])
        ]
        relation_name = self.get_relation_names(newState, context)
        newProperties = dataclasses.replace(
            newState.properties,
            schema=json.dumps(fields_array),
            relation_name=relation_name,
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = self._description(props)
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.ArrowNarrowRight,
                    incomingAliases=list(props.relation_name or []),
                )
                for port in component.ports.outputs
            ]
            return component.bindPorts(dataclasses.replace(component.ports, outputs=outputs))
        except (AttributeError, NameError, TypeError):
            return component

    @classmethod
    def _description(cls, props) -> str:
        # Follows the macro: with no column selected it returns its input unchanged
        columns = cls._names(props.columnNames)
        if not columns:
            return "No columns selected, rows pass through unchanged"
        if props.replaceIncomingType == "user":
            replaced = f"Values {str(props.incomingUserValue or '').strip()} in {columns}"
        else:
            replaced = f"Nulls in {columns}"
        filled = {"average": "the average", "median": "the median", "mode": "the mode"}.get(props.replaceWithType)
        if filled is None:
            filled = str(props.replaceWithUserValue or "").strip() or "a value"
        return f"{replaced} replaced with {filled}"

    @staticmethod
    def _names(items) -> str:
        # "a, b, c +2 more"
        items = [str(i) for i in (items or []) if str(i).strip()]
        return ", ".join(items[:3]) + (f" +{len(items) - 3} more" if len(items) > 3 else "")

    def apply(self, props: ImputationProperties) -> str:
        resolved_macro_name = f"{self.projectName}.{self.name}"
        arguments = [
            str(props.relation_name),
            props.schema,
            str(props.columnNames),
            "'" + props.replaceIncomingType + "'",
            # a user value is SQL text ('abc', -1, ...): as a Jinja string literal (json.dumps) the macro receives it
            # exactly; the old '...' with '' for a quote lost the quote, Jinja reading 'it''s' as 'it' 's'
            json.dumps(str(props.incomingUserValue), ensure_ascii=False),
            "'" + props.replaceWithType + "'",
            json.dumps(str(props.replaceWithUserValue), ensure_ascii=False),
            str(props.includeImputedIndicator).lower(),
            str(props.outputImputedAsSeparateField).lower(),
        ]
        params = ",".join(arguments)
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        parametersMap = self.convertToParameterMap(properties.parameters)

        def _parse_py_literal(raw, default):
            # apply() emits list params as str(<python value>) (single-quoted
            # repr), so the inverse is ast.literal_eval — NOT json.loads
            raw = (raw or "").strip()
            if not raw:
                return default
            try:
                return ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                return default

        def _jinja_string(source):
            # the value of a Jinja string token such as "a \\"b\\"", read without evaluating anything
            node = Environment().parse("{{ " + source + " }}").body[0].nodes[0]
            if not (isinstance(node, nodes.Const) and isinstance(node.value, str)):
                raise ValueError(source)
            return node.value

        def _user_value(name):
            raw = (parametersMap.get(name) or "").strip()
            if raw.startswith('"'):
                try:
                    return _jinja_string(raw)
                except Exception:
                    pass
            # written before the values were escaped: '...' with '' for a quote
            return raw.strip("'").replace("''", "'")

        return Imputation.ImputationProperties(
            relation_name=_parse_py_literal(parametersMap.get("relation_name"), []),
            schema=parametersMap.get("schema", "[]"),
            columnNames=_parse_py_literal(parametersMap.get("columnNames"), []),
            replaceIncomingType=parametersMap.get("replaceIncomingType", "null_val").strip("'"),
            incomingUserValue=_user_value("incomingUserValue"),
            replaceWithType=parametersMap.get("replaceWithType", "average").strip("'"),
            replaceWithUserValue=_user_value("replaceWithUserValue"),
            includeImputedIndicator=parametersMap.get("includeImputedIndicator", "false").lower() == "true",
            outputImputedAsSeparateField=parametersMap.get("outputImputedAsSeparateField", "false").lower() == "true",
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("columnNames", json.dumps(properties.columnNames)),
                MacroParameter("replaceIncomingType", "'" + properties.replaceIncomingType + "'"),
                MacroParameter("incomingUserValue", json.dumps(str(properties.incomingUserValue), ensure_ascii=False)),
                MacroParameter("replaceWithType", "'" + properties.replaceWithType + "'"),
                MacroParameter("replaceWithUserValue", json.dumps(str(properties.replaceWithUserValue), ensure_ascii=False)),
                MacroParameter("includeImputedIndicator", str(properties.includeImputedIndicator).lower()),
                MacroParameter("outputImputedAsSeparateField", str(properties.outputImputedAsSeparateField).lower()),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        try:
            _raw = component.ports.inputs[0].schema
            schema = json.loads(_raw) if isinstance(_raw, str) else (_raw or {})
        except Exception:
            schema = {"fields": []}
        fields_array = [
            {"name": f.get("name"), "dataType": f.get("dataType", {}).get("type", "string")}
            for f in schema.get("fields", [])
        ]
        relation_name = self.get_relation_names(component, context)
        newProperties = dataclasses.replace(
            component.properties,
            schema=json.dumps(fields_array),
            relation_name=relation_name,
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def _parse_user_value(self, s: str):
        try:
            return float(s)
        except (ValueError, TypeError):
            return None

    def _replacement_value(self, df: DataFrame, col_name: str, replace_with_type: str,
                           replace_with_user: str, replace_incoming_type: str, incoming_user: str):
        c = col(col_name)
        if replace_incoming_type == "null_val":
            filter_expr = c.isNotNull()
        else:
            uv = self._parse_user_value(incoming_user)
            filter_expr = (c.isNull()) | (c != uv) if uv is not None else c.isNotNull()

        filtered = df.filter(filter_expr)

        if replace_with_type == "average":
            row = filtered.agg(mean(c).alias("r")).first()
            return row["r"] if row and row["r"] is not None else None
        if replace_with_type == "median":
            quantiles = filtered.stat.approxQuantile(col_name, [0.5], 0.01)
            return quantiles[0] if quantiles else None
        if replace_with_type == "mode":
            mode_row = filtered.groupBy(c).count().orderBy(desc("count")).first()
            return mode_row[0] if mode_row else None
        if replace_with_type == "user":
            return self._parse_user_value(replace_with_user)
        return None

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        column_names = self.props.columnNames
        replace_incoming_type = self.props.replaceIncomingType
        incoming_user_value = self.props.incomingUserValue
        replace_with_type = self.props.replaceWithType
        replace_with_user_value = self.props.replaceWithUserValue
        include_indicator = self.props.includeImputedIndicator
        output_separate = self.props.outputImputedAsSeparateField
        from pyspark.sql.functions import col, lit, when
        if not column_names:
            return in0

        exprs = []
        for cname in in0.columns:
            if cname not in column_names:
                exprs.append(col(cname))
                continue

            repl = self._replacement_value(
                in0, cname, replace_with_type, replace_with_user_value,
                replace_incoming_type, incoming_user_value
            )
            repl_lit = lit(repl) if repl is not None else lit(None)

            if replace_incoming_type == "null_val":
                is_imputed = col(cname).isNull()
            else:
                uv = self._parse_user_value(incoming_user_value)
                is_imputed = (col(cname) == uv) if uv is not None else lit(False)

            imputed_val = when(is_imputed, repl_lit).otherwise(col(cname))

            if output_separate:
                exprs.append(col(cname))
                exprs.append(imputed_val.alias(cname + "_ImputedValue"))
                if include_indicator:
                    exprs.append(when(is_imputed, 1).otherwise(0).alias(cname + "_Indicator"))
            else:
                exprs.append(imputed_val.alias(cname))
                if include_indicator:
                    exprs.append(when(is_imputed, 1).otherwise(0).alias(cname + "_Indicator"))

        return in0.select(*exprs)
