import ast
import dataclasses
import json
import re
from collections import defaultdict

from prophecy.cb.sql.Component import *
from prophecy.cb.server.base.ComponentBuilderBase import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *

from pyspark.sql import SparkSession, Window, DataFrame
from pyspark.sql.functions import row_number, count, lit, expr


@dataclass(frozen=True)
class ColumnExpr:
    expression: str
    format: Optional[str]


@dataclass(frozen=True)
class OrderByRule:
    expression: ColumnExpr
    sortType: str = "asc"
    _row_id: Optional[str] = None


class Sample(MacroSpec):
    name: str = "Sample"
    projectName: str = "prophecy_basics"
    category: str = "Prepare"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class SampleProperties(MacroProperties):
        # properties for the component with default values
        dataColumns: Optional[List[str]] = field(default_factory=list)
        schema: str = ""
        relation_name: List[str] = field(default_factory=list)
        # Current Tab
        sampleLevelSelection: str = "sampleDataset"
        # From Create Samples Side
        randomSeed: int = 1002
        # From Create Samples Side
        currentModeSelection: str = "firstN"
        numberN: int = 80
        orderByColumns: List[OrderByRule] = field(default_factory=list)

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

    def dialog(self) -> Dialog:
        order_by_table = BasicTable(
            "OrderByTable",
            height="200px",
            columns=[
                Column(
                    "Order By Columns",
                    "expression.expression",
                    ExpressionBox(ignoreTitle=True, language="sql")
                    .bindPlaceholders()
                    .withSchemaSuggestions()
                    .bindLanguage("${record.expression.format}"),
                ),
                Column(
                    "Sort strategy",
                    "sortType",
                    SelectBox("")
                    .addOption("ascending nulls first", "asc")
                    .addOption("ascending nulls last", "asc_nulls_last")
                    .addOption("descending nulls first", "desc_nulls_first")
                    .addOption("descending nulls last", "desc"),
                    width="25%",
                ),
            ],
        )

        sample = (
            StackLayout(gap=("1rem"), height=("100bh"))
            .addElement(
                StepContainer(gap=("1rem")).addElement(
                    Step().addElement(
                        StackLayout(height="100%")
                        .addElement(
                            SelectBox("Sampling Level")
                            .addOption("Sample from Entire Dataset", "sampleDataset")
                            .addOption("Sample from Within Group", "sampleGroup")
                            .bindProperty("sampleLevelSelection")
                        )
                        .addElement(
                            SelectBox("Sample Type")
                            .addOption(
                                "Random N Rows", "randomN"
                            )  # Returns random N rows.
                            .addOption(
                                "Random N% of rows", "randomNPercent"
                            )  # Returns N percent of rows. This option requires the data to pass through the tool twice: once to calculate the count of rows and again to return the specified percent of rows.
                            .addOption(
                                "First N rows", "firstN"
                            )  # Returns every row in the data from the beginning of the data through row N.
                            .addOption(
                                "Last N rows", "lastN"
                            )  # Starting from the row that is N rows away from the end of the data, returns every row through to the end of the data.
                            .addOption(
                                "Every Nth row", "oneOfN"
                            )  # Returns the first row of every group of N rows.
                            .addOption(
                                "Skip first N rows", "skipN"
                            )  # Returns all rows in the data starting after row N.
                            .addOption(
                                "1 in N chance per row", "oneInN"
                            )  # Randomly determines if each row is included in the sample, independent of the inclusion of any other rows. This method of selection results in N being an approximation.
                            .addOption(
                                "First N% of rows", "nPercent"
                            )  # Returns N percent of rows. This option requires the data to pass through the tool twice: once to calculate the count of rows and again to return the specified percent of rows.
                            .bindProperty("currentModeSelection")
                        )
                    )
                )
            )
            .addElement(
                Condition()
                .ifEqual(
                    PropExpr("component.properties.sampleLevelSelection"),
                    StringExpr("sampleGroup"),
                )
                .then(
                    StepContainer().addElement(
                        Step().addElement(
                            SchemaColumnsDropdown(
                                "Grouping Columns", appearance="minimal"
                            )
                            .withMultipleSelection()
                            .bindSchema("component.ports.inputs[0].schema")
                            .bindProperty("dataColumns")
                            .showErrorsFor("dataColumns")
                        )
                    )
                )
            )
            .addElement(
                Condition()
                .ifEqual(
                    PropExpr("component.properties.currentModeSelection"),
                    StringExpr("firstN"),
                )
                .then(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Order rows (optional)"))
                            .addElement(order_by_table.bindProperty("orderByColumns"))
                        )
                    )
                )
                .otherwise(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.currentModeSelection"),
                        StringExpr("lastN"),
                    )
                    .then(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%")
                                .addElement(TitleElement("Order rows (optional)"))
                                .addElement(order_by_table.bindProperty("orderByColumns"))
                            )
                        )
                    )
                )
            )
            .addElement(
                StepContainer()
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.currentModeSelection"),
                        StringExpr("nPercent"),
                    )
                    .then(
                        Step().addElement(
                            NumberBox(
                                "Sample Value (Percentage of records)", placeholder=80
                            ).bindProperty("numberN")
                        )
                    )
                    .otherwise(
                        Condition()
                        .ifEqual(
                            PropExpr("component.properties.currentModeSelection"),
                            StringExpr("randomNPercent"),
                        )
                        .then(
                            Step().addElement(
                                NumberBox(
                                    "Sample Value (Percentage of records)",
                                    placeholder=80,
                                ).bindProperty("numberN")
                            )
                        )
                        .otherwise(
                            Step().addElement(
                                NumberBox(
                                    "Sample Value (Number of records)", placeholder=100
                                ).bindProperty("numberN")
                            )
                        )
                    )
                )
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.currentModeSelection"),
                        StringExpr("randomNPercent"),
                    )
                    .then(
                        Step().addElement(
                            NumberBox(
                                "Random Seed for Sample", placeholder=1001
                            ).bindProperty("randomSeed")
                        )
                    )
                    .otherwise(
                        Condition()
                        .ifEqual(
                            PropExpr("component.properties.currentModeSelection"),
                            StringExpr("randomN"),
                        )
                        .then(
                            Step().addElement(
                                NumberBox(
                                    "Random Seed for Sample", placeholder=1001
                                ).bindProperty("randomSeed")
                            )
                        )
                    )
                )
            )
        )

        # TODO: Conditions -> for validation, headings etc.

        return Dialog("Macro").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(sample)
        )

    def _validate_data_columns(self, component: Component) -> List[Diagnostic]:
        diagnostics = []
        missingDataColumns = []
        if not component.properties.dataColumns:
            diagnostics.append(
                Diagnostic(
                    "properties.dataColumns",
                    "Choose at least one grouping column, or switch Sampling Level to 'Sample from Entire Dataset'.",
                    SeverityLevelEnum.Error,
                )
            )
        if self._is_empty_schema(component.ports.inputs[0].schema):
            if component.properties.dataColumns:
                diagnostics.append(
                    Diagnostic(
                        "properties.dataColumns",
                        "Input schema is empty.",
                        SeverityLevelEnum.Warning,
                    )
                )
        else:
            schemaFields = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
            fieldsArray = [field["name"].upper() for field in schemaFields["fields"]]

            for col in component.properties.dataColumns:
                if col.upper() not in fieldsArray:
                    missingDataColumns.append(col)

        if missingDataColumns:
            diagnostics.append(
                Diagnostic(
                    "properties.dataColumns",
                    f"Data columns {missingDataColumns} are not present in input schema.",
                    SeverityLevelEnum.Error,
                )
            )
        return diagnostics

    def _validate_sample_size(self, component: Component) -> List[Diagnostic]:
        diagnostics = []
        if component.properties.numberN is None:
            diagnostics.append(
                Diagnostic(
                    "properties.numberN",
                    "Sample Value is required.",
                    SeverityLevelEnum.Error,
                )
            )
            return diagnostics

        mode = component.properties.currentModeSelection
        number = component.properties.numberN
        if mode in ("nPercent", "randomNPercent"):
            if number <= 0:
                diagnostics.append(
                    Diagnostic(
                        "properties.numberN",
                        "Sample Value must be greater than 0 percent.",
                        SeverityLevelEnum.Error,
                    )
                )
            elif number > 100:
                diagnostics.append(
                    Diagnostic(
                        "properties.numberN",
                        "Sample Value above 100 percent is treated as 100 percent.",
                        SeverityLevelEnum.Warning,
                    )
                )
        elif mode == "skipN":
            if number < 0:
                diagnostics.append(
                    Diagnostic(
                        "properties.numberN",
                        "Sample Value must be 0 or more.",
                        SeverityLevelEnum.Error,
                    )
                )
        elif number < 1:
            diagnostics.append(
                Diagnostic(
                    "properties.numberN",
                    "Sample Value must be at least 1.",
                    SeverityLevelEnum.Error,
                )
            )
        return diagnostics

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:

        diagnostics = super(Sample, self).validate(context, component)

        if component.properties.sampleLevelSelection == "sampleGroup":
            diagnostics.extend(self._validate_data_columns(component))
        diagnostics.extend(self._validate_sample_size(component))
        if component.properties.currentModeSelection in ("firstN", "lastN"):
            for idx, rule in enumerate(component.properties.orderByColumns):
                expr_text = (rule.expression.expression or "").strip()
                if rule.sortType and expr_text == "":
                    diagnostics.append(
                        Diagnostic(
                            f"component.properties.orderByColumns[{idx}].expression.expression",
                            "Order column expression is required when a sort direction is selected.",
                            SeverityLevelEnum.Error,
                        )
                    )
        # Validate the component's state
        # 1. For 2 First N% of rows should be <= 100%
        # 2. For 1, Estimation and Validation estimates should be <= 1
        # 3. For 2, for all else N < total num rows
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
                "firstN": f"First {props.numberN} rows",
                "lastN": f"Last {props.numberN} rows",
                "skipN": f"Rows after the first {props.numberN}",
                "randomN": f"Random {props.numberN} rows",
                "randomNPercent": f"Random {props.numberN}% of rows",
                "nPercent": f"First {props.numberN}% of rows",
                "oneOfN": f"One row in every {props.numberN}",
                "oneInN": f"Rows kept with 1 in {props.numberN} chance",
            }.get(props.currentModeSelection, "Sampled rows")
            if props.sampleLevelSelection == "sampleGroup":
                description += " per group"
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.PercentB if props.currentModeSelection in ("randomNPercent", "nPercent", "oneInN") else PortIconEnum.FilterLines,
                    incomingAliases=list(props.relation_name or []),
                )
                for port in component.ports.outputs
            ]
            return component.bindPorts(dataclasses.replace(component.ports, outputs=outputs))
        except (AttributeError, NameError, TypeError):
            return component

    def apply(self, props: SampleProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"
        if props.sampleLevelSelection == "sampleDataset":
            dataColumns = []
        else:
            dataColumns = props.dataColumns

        order_rules: List[dict] = [
            {"expression": {"expression": expr}, "sortType": r.sortType}
            for r in props.orderByColumns
            for expr in [(r.expression.expression or "").strip()]
            if expr
        ] if props.currentModeSelection in ("firstN", "lastN") else []

        def safe_str(val):
            if val is None or val == "":
                return "''"
            if isinstance(val, list):
                return str(val)
            # Escape backslashes and single quotes so values containing
            # apostrophes (e.g. column names like "Feb' 24" in the schema)
            # remain a valid Jinja string literal in the generated macro call.
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'"

        non_empty_param = ",".join(
            [
                str(props.relation_name),
                safe_str(props.schema),
                safe_str(props.sampleLevelSelection),
                safe_str(dataColumns),
                str(props.randomSeed),
                safe_str(props.currentModeSelection),
                str(props.numberN),
                safe_str(order_rules),
            ]
        )

        return f"{{{{ {resolved_macro_name}({non_empty_param}) }}}}"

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

        def _parse_order_columns(raw: str) -> List[OrderByRule]:
            order_list = _parse_py_literal(raw, [])
            return [
                OrderByRule(
                    expression=ColumnExpr(
                        expression=r.get("expression", {}).get("expression", "") or "",
                        format=r.get("expression", {}).get("format", "sql") or "sql",
                    ),
                    sortType=r.get("sortType", "asc") or "asc",
                )
                for r in order_list
            ]

        data_columns = _parse_py_literal(parametersMap.get("dataColumns"), [])
        sample_level_selection = (
            (parametersMap.get("sampleLevelSelection") or "").lstrip("'").rstrip("'")
        )
        if sample_level_selection == "":
            sample_level_selection = "sampleGroup" if data_columns else "sampleDataset"

        props = Sample.SampleProperties(
            relation_name=_parse_py_literal(parametersMap.get("relation_name"), []),
            schema=(parametersMap.get("schema") or "").lstrip("'").rstrip("'"),
            sampleLevelSelection=sample_level_selection,
            dataColumns=data_columns,
            randomSeed=int(str(parametersMap.get("randomSeed", 1002)).lstrip("'").rstrip("'")),
            currentModeSelection=(parametersMap.get("currentModeSelection") or "''").lstrip("'").rstrip("'"),
            numberN=int(str(parametersMap.get("numberN", 80)).lstrip("'").rstrip("'")),
            orderByColumns=_parse_order_columns(parametersMap.get("orderByColumns")),
        )
        return props

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        order_by_json = json.dumps(
            [
                {
                    "expression": {
                        "expression": r.expression.expression or "",
                        "format": r.expression.format or "sql",
                    },
                    "sortType": r.sortType or "asc",
                }
                for r in (properties.orderByColumns or [])
            ]
        )
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("sampleLevelSelection", str(properties.sampleLevelSelection)),
                MacroParameter("dataColumns", json.dumps(properties.dataColumns)),
                MacroParameter("randomSeed", str(properties.randomSeed)),
                MacroParameter("currentModeSelection", str(properties.currentModeSelection)),
                MacroParameter("numberN", str(properties.numberN)),
                MacroParameter("orderByColumns", order_by_json),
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
        return self._with_port_hints(replace(
            component,
            properties=replace(
                component.properties,
                relation_name=relation_name,
                schema=json.dumps(fields_array),
            ),
        ))
