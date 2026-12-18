import ast
import dataclasses
import json

import re
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *

from pyspark.sql import *
from pyspark.sql.functions import *


class CountRecords(MacroSpec):
    name: str = "CountRecords"
    projectName: str = "prophecy_basics"
    category: str = "Transform"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class CountRecordsProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        schema: str = ""
        column_names: List[str] = field(default_factory=list)
        count_method: str = "count_all_records"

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
    def _is_empty_schema(schema) -> bool:
        # A schema is None or "" until the upstream schema has been inferred
        return schema is None or (isinstance(schema, str) and not schema.strip())

    @staticmethod
    def _field_names(schema):
        try:
            return {field["name"] for field in json.loads(schema)}
        except (TypeError, ValueError, KeyError):
            return None

    def dialog(self) -> Dialog:
        count_radio_box = (
            RadioGroup("Select count option")
            .addOption(
                "Count total number of records",
                "count_all_records",
                description=(
                    "This option will return the total row count of input table"
                ),
            )
            .addOption(
                "Count non-null records in selected columns",
                "count_non_null_records",
                description="This option will return the total row count excluding NULLs for the selected column(s)",
            )
            .addOption(
                "Count distinct non-null records in selected columns",
                "count_distinct_records",
                description="This option will return the distinct row count excluding NULLs for the selected column(s)",
            )
            .setOptionType("button")
            .setVariant("medium")
            .setButtonStyle("solid")
            .bindProperty("count_method")
        )

        dialog = Dialog("count_records_dialog_box").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height="100%")
                .addElement(
                    StepContainer().addElement(Step().addElement(count_radio_box))
                )
                .addElement(
                    Condition()
                    .ifNotEqual(
                        PropExpr("component.properties.count_method"),
                        StringExpr("count_all_records"),
                    )
                    .then(
                        StepContainer().addElement(
                            Step().addElement(
                                Condition()
                                .ifNotEqual(
                                    PropExpr("component.properties.count_method"),
                                    StringExpr("count_all_records"),
                                )
                                .then(
                                    StackLayout(height="100%")
                                    .addElement(TitleElement("Select columns to count"))
                                    .addElement(
                                        SchemaColumnsDropdown("", appearance="minimal")
                                        .withMultipleSelection()
                                        .bindSchema("component.ports.inputs[0].schema")
                                        .bindProperty("column_names")
                                    )
                                )
                            )
                        )
                    )
                )
            )
        )
        return dialog

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(CountRecords, self).validate(context, component)
        props = component.properties
        if props.count_method in ("count_non_null_records", "count_distinct_records"):
            known = self._field_names(props.schema)
            if len(props.column_names) == 0:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.column_names",
                        "Select at least one column to count.",
                        SeverityLevelEnum.Error,
                    )
                )
            elif known is not None:
                missing = [col for col in props.column_names if col not in known]
                if missing:
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.column_names",
                            f"These columns are not in the input: {', '.join(missing)}. Remove them or reconnect the input.",
                            SeverityLevelEnum.Error,
                        )
                    )
        if not props.relation_name or "" in props.relation_name:
            diagnostics.append(
                Diagnostic(
                    "component.properties.relation_name",
                    "Connect an input to this gem: the input has no name to count from.",
                    SeverityLevelEnum.Error,
                )
            )
        return diagnostics

    def onChange(
        self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        # Handle changes in the component's state and return the new state
        if self._is_empty_schema(newState.ports.inputs[0].schema):
            raise ValueError(f"{self.name}: input schema is empty")
        schema = (json.loads(newState.ports.inputs[0].schema) if isinstance(newState.ports.inputs[0].schema, str) else (newState.ports.inputs[0].schema or {}))
        fields_array = [
            {"name": field["name"], "dataType": field["dataType"]["type"]}
            for field in schema["fields"]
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
            description = {
                "count_non_null_records": f"Count of non-null values in {self._names(props.column_names)}",
                "count_distinct_records": f"Count of distinct values in {self._names(props.column_names)}",
            }.get(props.count_method, "Count of all rows")
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.Sigma,
                    incomingAliases=list(props.relation_name or []),
                )
                for port in component.ports.outputs
            ]
            return component.bindPorts(dataclasses.replace(component.ports, outputs=outputs))
        except (AttributeError, NameError, TypeError):
            return component

    @staticmethod
    def _names(items) -> str:
        # "a, b, c +2 more"
        items = [str(i) for i in (items or []) if str(i).strip()]
        return ", ".join(items[:3]) + (f" +{len(items) - 3} more" if len(items) > 3 else "")

    def apply(self, props: CountRecordsProperties) -> str:
        # Generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        def safe_str(val):
            if val is None or val == "":
                return "''"
            if isinstance(val, list):
                return str(val)
            return f"'{val}'"

        arguments = [
            str(props.relation_name),
            safe_str(props.column_names),
            safe_str(props.count_method),
        ]

        params = ",".join(arguments)
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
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

        return CountRecords.CountRecordsProperties(
            relation_name=_parse_py_literal(parametersMap.get('relation_name'), []),
            schema=parametersMap.get("schema"),
            column_names=_parse_py_literal(parametersMap.get("column_names"), []),
            count_method=parametersMap.get('count_method').lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # Convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("column_names", json.dumps(properties.column_names)),
                MacroParameter("count_method", str(properties.count_method)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        if self._is_empty_schema(component.ports.inputs[0].schema):
            raise ValueError(f"{self.name}: input schema is empty")
        schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        fields_array = [
            {"name": field["name"], "dataType": field["dataType"]["type"]}
            for field in schema["fields"]
        ]
        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            schema=json.dumps(fields_array),
            relation_name=relation_name,
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        column_names = self.props.column_names
        count_method = self.props.count_method

        if count_method == "count_all_records":
            agg_exprs = [count(lit(1)).alias("total_records")]

        elif count_method == "count_non_null_records":
            if not column_names:
                agg_exprs = [count(lit(1)).alias("total_records")]
            else:
                agg_exprs = [count(col(c)).alias(f"{c}_count") for c in column_names]

        elif count_method == "count_distinct_records":
            if not column_names:
                agg_exprs = [count(lit(1)).alias("total_records")]
            else:
                agg_exprs = [countDistinct(col(c)).alias(f"{c}_distinct_count") for c in column_names]

        else:
            agg_exprs = [count(lit(1)).alias("total_records")]

        return in0.agg(*agg_exprs)
