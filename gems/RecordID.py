import ast
import dataclasses
import json

import re
from prophecy.cb.server.base.ComponentBuilderBase import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import DataFrame, Window, SparkSession
from pyspark.sql.functions import lpad, expr, row_number, lit, col


@dataclass(frozen=True)
class ColumnExpr:
    expression: str
    format: Optional[str]


@dataclass(frozen=True)
class OrderByRule:
    expression: ColumnExpr
    sortType: str = "asc"
    _row_id: Optional[str] = None


class RecordID(MacroSpec):
    name: str = "RecordID"
    projectName: str = "prophecy_basics"
    category: str = "Prepare"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class RecordIDProperties(MacroProperties):
        method: str = "incremental_id"
        incremental_id_column_name: str = "RecordID"
        incremental_id_starting_val: int = 1000
        incremental_id_type: str = "string"
        incremental_id_size: int = 6
        position: str = "first_column"
        generationMethod: str = "tableLevel"
        groupByColumnNames: List[str] = field(default_factory=list)
        relation_name: List[str] = field(default_factory=list)
        orders: List[OrderByRule] = field(default_factory=list)

    # -------------------------------------------------------------------------
    # Utility methods
    # -------------------------------------------------------------------------
    @staticmethod
    def _is_empty_schema(schema) -> bool:
        # A schema is None or "" until the upstream schema has been inferred
        return schema is None or (isinstance(schema, str) and not schema.strip())

    # -------------------------------------------------------------------------
    # UI definition
    # -------------------------------------------------------------------------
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

        generationMethod = (
            Condition()
            .ifEqual(
                PropExpr("component.properties.method"),
                StringExpr("incremental_id"),
            )
            .then(
                StepContainer().addElement(
                    Step().addElement(
                        StackLayout(height="100%").addElement(
                            RadioGroup("Record ID Generation Scope")
                            .addOption(
                                "Across entire table",
                                "tableLevel",
                                description="Generate a unique record ID for each row across the full dataset (no grouping).",
                            )
                            .addOption(
                                "Within each group",
                                "groupLevel",
                                description="Generate a unique record ID within each group defined by selected column(s).",
                            )
                            .setOptionType("button")
                            .setVariant("medium")
                            .setButtonStyle("solid")
                            .bindProperty("generationMethod")
                        )
                    )
                )
            )
        )

        return Dialog("Macro").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(gap="1rem", height="100%")
                .addElement(
                    SelectBox("Record Id generation method")
                    .addOption("UUID", "uuid")
                    .addOption("Incremental ID", "incremental_id")
                    .bindProperty("method")
                )
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.method"),
                        StringExpr("uuid"),
                    )
                    .then(
                        TextBox(
                            "Output Column Name", placeholder="RecordID"
                        ).bindProperty("incremental_id_column_name")
                    )
                )
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.method"),
                        StringExpr("incremental_id"),
                    )
                    .then(
                        ColumnsLayout(gap="1rem")
                        .addColumn(
                            TextBox(
                                "Output Column Name", placeholder="RecordID"
                            ).bindProperty("incremental_id_column_name")
                        )
                        .addColumn(
                            NumberBox(
                                "Starting Value",
                                placeholder="1000",
                                minValueVar=1,
                            ).bindProperty("incremental_id_starting_val")
                        )
                    )
                )
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.method"),
                        StringExpr("incremental_id"),
                    )
                    .then(
                        StackLayout().addElement(
                            ColumnsLayout(gap="1rem")
                            .addColumn(
                                SelectBox("Data type")
                                .addOption("string", "string")
                                .addOption("integer", "integer")
                                .bindProperty("incremental_id_type")
                            )
                            .addColumn(
                                Condition()
                                .ifEqual(
                                    PropExpr(
                                        "component.properties.incremental_id_type"
                                    ),
                                    StringExpr("string"),
                                )
                                .then(
                                    NumberBox(
                                        "Left-pad length",
                                        placeholder="6",
                                        minValueVar=0,
                                        maxValueVar=100,
                                    ).bindProperty("incremental_id_size")
                                )
                            )
                        )
                    )
                )
                .addElement(
                    SelectBox("Column position")
                    .addOption("add as first column", "first_column")
                    .addOption("add as last column", "last_column")
                    .bindProperty("position")
                )
                .addElement(generationMethod)
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.generationMethod"),
                        StringExpr("groupLevel"),
                    )
                    .then(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%")
                                .addElement(
                                    TitleElement("Configure Grouping and Sorting")
                                )
                                .addElement(TitleElement("Group By Columns"))
                                .addElement(
                                    SchemaColumnsDropdown("")
                                    .withMultipleSelection()
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("groupByColumnNames")
                                )
                                .addElement(
                                    TitleElement(
                                        "Order rows within each group (Optional)"
                                    )
                                )
                                .addElement(order_by_table.bindProperty("orders"))
                            )
                        )
                    )
                )
            )
        )

    # -------------------------------------------------------------------------
    # Validation
    # -------------------------------------------------------------------------
    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(RecordID, self).validate(context, component)
        props = component.properties

        # 1. OrderBy grid
        for idx, rule in enumerate(props.orders):
            expr_text = (rule.expression.expression or "").strip()
            if rule.sortType and expr_text == "":
                diagnostics.append(
                    Diagnostic(
                        f"properties.orders[{idx}].expression.expression",
                        "Order column expression is required when a sort direction is selected.",
                        SeverityLevelEnum.Error,
                    )
                )

        # 2. Record-ID column name
        if not (props.incremental_id_column_name or "").strip():
            diagnostics.append(
                Diagnostic(
                    "properties.incremental_id_column_name",
                    "Column name for the generated Record ID must not be empty.",
                    SeverityLevelEnum.Error,
                )
            )

        # 3. Group-by column validation
        input_schema = component.ports.inputs[0].schema
        if self._is_empty_schema(input_schema):
            if props.groupByColumnNames:
                diagnostics.append(
                    Diagnostic(
                        "properties.groupByColumnNames",
                        "Input schema is empty.",
                        SeverityLevelEnum.Warning,
                    )
                )
        elif props.groupByColumnNames:
            schema_fields = (
                json.loads(input_schema)
                if isinstance(input_schema, str)
                else input_schema
            )
            field_names_upper = {f["name"].upper() for f in schema_fields["fields"]}
            missing = [
                c
                for c in props.groupByColumnNames
                if c.upper() not in field_names_upper
            ]
            if missing:
                diagnostics.append(
                    Diagnostic(
                        "properties.groupByColumnNames",
                        f"Group-by column(s) not found in input schema: {', '.join(missing)}",
                        SeverityLevelEnum.Error,
                    )
                )

        return diagnostics

    # -------------------------------------------------------------------------
    # State change handler
    # -------------------------------------------------------------------------
    def onChange(
            self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        relation_name = self.get_relation_names(newState, context)
        newProperties = dataclasses.replace(
            newState.properties, relation_name=relation_name
        )

        if (
                oldState.properties.method == "incremental_id"
                and newState.properties.method == "uuid"
        ):
            return self._with_port_hints(
                newState.bindProperties(dataclasses.replace(newProperties, generationMethod="tableLevel"))
            )

        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = f"Adds {'UUID' if props.method == 'uuid' else 'row number'} column {props.incremental_id_column_name}"
            if props.generationMethod != "tableLevel" and props.groupByColumnNames:
                description += f" per {self._names(props.groupByColumnNames)}"
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.ColumnsC,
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

    @staticmethod
    def _jinja_string(value: str) -> str:
        escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{escaped}'"

    # -------------------------------------------------------------------------
    # Macro application
    # -------------------------------------------------------------------------
    def apply(self, props: RecordIDProperties) -> str:
        resolved_macro_name = f"{self.projectName}.{self.name}"

        order_rules: List[dict] = [
            {"expression": {"expression": expr}, "sortType": r.sortType}
            for r in props.orders
            for expr in [(r.expression.expression or "").strip()]
            if expr
        ]

        arguments = [
            str(props.relation_name),
            self._jinja_string(props.method),
            self._jinja_string(props.incremental_id_column_name),
            self._jinja_string(props.incremental_id_type),
            str(props.incremental_id_size),
            str(props.incremental_id_starting_val),
            self._jinja_string(props.generationMethod),
            self._jinja_string(props.position),
            str(props.groupByColumnNames),
            str(order_rules),
        ]

        params = ",".join(arguments)
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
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

        defaults = RecordID.RecordIDProperties()

        def _string(name: str) -> str:
            raw = (parametersMap.get(name) or "").strip()
            if not raw:
                return getattr(defaults, name)
            try:
                value = ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                return raw.lstrip("'").rstrip("'")
            return value if isinstance(value, str) else raw

        def _number(name: str):
            default = getattr(defaults, name)
            value = _parse_py_literal(parametersMap.get(name), default)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return default
            return int(value) if isinstance(value, float) and value.is_integer() else value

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

        return RecordID.RecordIDProperties(
            relation_name=_parse_py_literal(parametersMap.get('relation_name'), []),
            method=_string('method'),
            incremental_id_column_name=_string('incremental_id_column_name'),
            incremental_id_type=_string('incremental_id_type'),
            incremental_id_size=_number("incremental_id_size"),
            incremental_id_starting_val=_number("incremental_id_starting_val"),
            generationMethod=_string('generationMethod'),
            position=_string('position'),
            groupByColumnNames=_parse_py_literal(parametersMap.get("groupByColumnNames"), []),
            orders=_parse_order_columns(parametersMap.get("orders")),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        order_by_json = json.dumps(
            [
                {
                    "expression": {
                        "expression": r.expression.expression or "",
                        "format": r.expression.format or "sql",
                    },
                    "sortType": r.sortType or "asc",
                }
                for r in (properties.orders or [])
            ]
        )
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("method", properties.method),
                MacroParameter(
                    "incremental_id_column_name", properties.incremental_id_column_name
                ),
                MacroParameter("incremental_id_type", properties.incremental_id_type),
                MacroParameter(
                    "incremental_id_size", str(properties.incremental_id_size)
                ),
                MacroParameter(
                    "incremental_id_starting_val",
                    str(properties.incremental_id_starting_val),
                ),
                MacroParameter("generationMethod", properties.generationMethod),
                MacroParameter("position", properties.position),
                MacroParameter(
                    "groupByColumnNames", json.dumps(properties.groupByColumnNames)
                ),
                MacroParameter("orders", order_by_json),
            ],
        )

    # -------------------------------------------------------------------------
    # Port slug update
    # -------------------------------------------------------------------------
    def updateInputPortSlug(self, component: Component, context: SqlContext):
        relation_name = self.get_relation_names(component, context)
        newProperties = dataclasses.replace(
            component.properties, relation_name=relation_name
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        method = self.props.method
        record_id_column_name = self.props.incremental_id_column_name
        incremental_id_type = self.props.incremental_id_type
        incremental_id_size = int(self.props.incremental_id_size)
        incremental_id_starting_val = int(self.props.incremental_id_starting_val)
        generationMethod = self.props.generationMethod
        position = self.props.position
        groupByColumnNames = self.props.groupByColumnNames
        order_rules = self.props.orders

        if method == "uuid":
            id_col = expr("uuid()").alias(record_id_column_name)
        elif method == "incremental_id":
            orderRules = map(lambda x:
                             expr(x.expression.expression).asc() if (
                                     x.sortType == "asc") else expr(x.expression.expression).asc_nulls_last()
                             if (x.sortType == "asc_nulls_last") else expr(x.expression.expression).desc_nulls_first() if (
                                     x.sortType == "desc_nulls_first") else expr(x.expression.expression).desc(),
                             order_rules) if len(order_rules) > 0 else [lit(1)]

            if generationMethod == "groupLevel" and len(groupByColumnNames) > 0:
                partition_cols = [col(c) for c in groupByColumnNames]
                window_spec = Window.partitionBy(*partition_cols).orderBy(*orderRules)
            else:
                window_spec = Window.orderBy(*orderRules)
            rn = row_number().over(window_spec) + (incremental_id_starting_val - 1)
            if incremental_id_type == "string":
                id_col = lpad(rn.cast("string"), incremental_id_size, "0").alias(record_id_column_name)
            else:
                id_col = rn.alias(record_id_column_name)
        else:
            id_col = expr("uuid()").alias(record_id_column_name)

        existing_cols = in0.columns
        if position == "first_column":
            select_exprs = [id_col] + [col(c) for c in existing_cols]
        else:
            select_exprs = [col(c) for c in existing_cols] + [id_col]

        result_df = in0.select(*select_exprs)
        return result_df
