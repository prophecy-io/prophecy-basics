import dataclasses
import json

import re
from jinja2 import Environment, TemplateSyntaxError, nodes
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import expr, lit, col


class DynamicSelect(MacroSpec):
    name: str = "DynamicSelect"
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

    @dataclass(frozen=True)
    class DynamicSelectProperties(MacroProperties):
        selectUsing: str = "SELECT_FIELD_TYPES"
        boolTypeChecked: bool = False
        strTypeChecked: bool = False
        intTypeChecked: bool = False
        shortTypeChecked: bool = False
        byteTypeChecked: bool = False
        longTypeChecked: bool = False
        floatTypeChecked: bool = False
        doubleTypeChecked: bool = False
        decimalTypeChecked: bool = False
        binaryTypeChecked: bool = False
        dateTypeChecked: bool = False
        timestampTypeChecked: bool = False
        structTypeChecked: bool = False
        schema: str = ""
        relation_name: List[str] = field(default_factory=list)
        targetTypes: str = ""
        customExpression: str = ""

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
        return Dialog("DynamicSelect").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(VerticalDivider(), width="content")
            .addColumn(
                StackLayout(gap=("1rem"), height=("100%"))
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Configuration"))
                            .addElement(
                                SelectBox("")
                                .addOption("Select field types", "SELECT_FIELD_TYPES")
                                .addOption("Select via expression", "SELECT_EXPR")
                                .bindProperty("selectUsing")
                            )
                        )
                    )
                )
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%").addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr("component.properties.selectUsing"),
                                    StringExpr("SELECT_FIELD_TYPES"),
                                )
                                .then(
                                    Condition()
                                    .ifEqual(PropExpr("$.sql.metainfo.providerType"), StringExpr("snowflake"))
                                    .then(
                                        StackLayout(gap=("1rem"), width="50%")
                                        .addElement(TitleElement("Select Field types"))
                                        .addElement(Checkbox("Number", "intTypeChecked"))
                                        .addElement(Checkbox("Float", "floatTypeChecked"))
                                        .addElement(Checkbox("String", "strTypeChecked"))
                                        .addElement(Checkbox("Binary", "binaryTypeChecked"))                                                                                                                                                                                                  
                                        .addElement(Checkbox("Boolean", "boolTypeChecked"))
                                        .addElement(Checkbox("Date", "dateTypeChecked"))
                                        .addElement(Checkbox("Timestamp", "timestampTypeChecked"))
                                        .addElement(Checkbox("Variant", "structTypeChecked"))                           
                                    )
                                    .otherwise(
                                        StackLayout(gap=("1rem"), width="50%")
                                        .addElement(TitleElement("Select Field types"))
                                        .addElement(Checkbox("Boolean", "boolTypeChecked"))
                                        .addElement(Checkbox("String", "strTypeChecked"))
                                        .addElement(Checkbox("Integer", "intTypeChecked"))
                                        .addElement(Checkbox("Short", "shortTypeChecked"))
                                        .addElement(Checkbox("Byte", "byteTypeChecked"))
                                        .addElement(Checkbox("Long", "longTypeChecked"))
                                        .addElement(Checkbox("Float", "floatTypeChecked"))
                                        .addElement(Checkbox("Double", "doubleTypeChecked"))
                                        .addElement(Checkbox("Decimal", "decimalTypeChecked"))
                                        .addElement(Checkbox("Binary", "binaryTypeChecked"))
                                        .addElement(Checkbox("Date", "dateTypeChecked"))
                                        .addElement(Checkbox("Timestamp", "timestampTypeChecked"))
                                        .addElement(Checkbox("Struct", "structTypeChecked"))                                        
                                    )
                                )
                                .otherwise(
                                    StackLayout()
                                    .addElement(
                                        TextBox("Enter Custom SQL Expression")
                                        .bindPlaceholder(
                                            """contains(column_name, 'user')"""
                                        )
                                        .bindProperty("customExpression")
                                    )
                                    .addElement(
                                        AlertBox(
                                            variant="success",
                                            _children=[
                                                Markdown(
                                                    "We can use following metadata columns in our expressions"
                                                    "\n"
                                                    "* **column_name** - Name of column, eg. name, country\n"
                                                    "* **column_type** - Type of column, eg. String \n"
                                                    "* **field_number** - Index of column in dataframe, eg. 0 for first column\n"
                                                )
                                            ],
                                        )
                                    )
                                )
                            )
                        )
                    )
                )
            )
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(DynamicSelect, self).validate(context, component)
        if component.properties.selectUsing == "SELECT_FIELD_TYPES" and not (
                component.properties.boolTypeChecked
                or component.properties.strTypeChecked
                or component.properties.intTypeChecked
                or component.properties.shortTypeChecked
                or component.properties.byteTypeChecked
                or component.properties.longTypeChecked
                or component.properties.floatTypeChecked
                or component.properties.doubleTypeChecked
                or component.properties.decimalTypeChecked
                or component.properties.binaryTypeChecked
                or component.properties.dateTypeChecked
                or component.properties.timestampTypeChecked
                or component.properties.structTypeChecked
        ):
            diagnostics.append(
                Diagnostic(
                    "component.properties.selectUsing",
                    "Please select a field type from the options available",
                    SeverityLevelEnum.Error,
                )
            )

        if component.properties.selectUsing == "SELECT_EXPR":
            if not component.properties.customExpression.strip():
                diagnostics.append(
                    Diagnostic(
                        "component.properties.customExpression",
                        "Please provide an expression",
                        SeverityLevelEnum.Error,
                    )
                )

        if any(not (name or "").strip() for name in component.properties.relation_name or []):
            diagnostics.append(
                Diagnostic(
                    "component.properties.relation_name",
                    "Connect an input to DynamicSelect",
                    SeverityLevelEnum.Error,
                )
            )

        return diagnostics

    def onChange(
            self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        # Handle changes in the component's state and return the new state
        target_types = []
        if newState.properties.boolTypeChecked:
            target_types.append("Boolean")
        if newState.properties.strTypeChecked:
            target_types.append("String")
        if newState.properties.intTypeChecked:
            target_types.append("Integer")
        if newState.properties.shortTypeChecked:
            target_types.append("Short")
        if newState.properties.byteTypeChecked:
            target_types.append("Byte")
        if newState.properties.longTypeChecked:
            target_types.append("Long")
        if newState.properties.floatTypeChecked:
            target_types.append("Float")
        if newState.properties.doubleTypeChecked:
            target_types.append("Double")
        if newState.properties.decimalTypeChecked:
            target_types.append("Decimal")
        if newState.properties.binaryTypeChecked:
            target_types.append("Binary")
        if newState.properties.dateTypeChecked:
            target_types.append("Date")
        if newState.properties.timestampTypeChecked:
            target_types.append("Timestamp")
        if newState.properties.structTypeChecked:
            target_types.append("Struct")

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
            targetTypes=json.dumps(target_types),
            relation_name=relation_name,
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = (
                "Columns chosen by an expression"
                if props.selectUsing == "SELECT_EXPR"
                else (f"Columns of type {props.targetTypes}" if props.targetTypes else "Columns chosen by type")
            )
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

    def apply(self, props: DynamicSelectProperties) -> str:

        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        arguments = [
            str(props.relation_name),
            props.schema,
            props.targetTypes,
            "'" + props.selectUsing + "'",
            # a Jinja string literal Jinja reads back as exactly the SQL (backslashes and double quotes escaped)
            json.dumps(str(props.customExpression), ensure_ascii=False),
            ]
        params = ",".join(arguments)
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        def _jinja_string_literal(source: str) -> str:
            """The value of a constant Jinja string token, without evaluating anything; ValueError for any other source."""
            try:
                parsed = Environment().parse("{{ " + source + " }}")
            except (TemplateSyntaxError, TypeError) as exc:
                raise ValueError("expected a constant Jinja string") from exc
            body = parsed.body
            if (len(body) != 1 or not isinstance(body[0], nodes.Output) or len(body[0].nodes) != 1
                    or not isinstance(body[0].nodes[0], nodes.Const) or not isinstance(body[0].nodes[0].value, str)):
                raise ValueError("expected a constant Jinja string")
            return body[0].nodes[0].value

        def _is_quoted(value) -> bool:
            # apply() writes enum arguments quoted; unloadProperties() stores them raw
            value = (value or "").strip()
            return len(value) >= 2 and value[0] == value[-1] and value[0] in "'\""

        parametersMap = self.convertToParameterMap(properties.parameters)
        targetTypesList = json.loads(
            parametersMap.get("targetTypes").replace("'", '"')
        )  # Parse targetTypes once
        select_using = parametersMap.get("selectUsing") or ""
        # Code from apply() quotes selectUsing; saved state (unloadProperties) holds every value raw
        from_code = _is_quoted(select_using)

        def _expression():
            # Code holds the SQL as a Jinja string literal: read it the way Jinja does, so code written before it
            # was escaped keeps the meaning it ran with
            raw = parametersMap.get("customExpression") or ""
            if from_code:
                try:
                    return _jinja_string_literal(raw)
                except ValueError:
                    return raw.lstrip('"').rstrip('"')
            return raw

        return DynamicSelect.DynamicSelectProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            schema=parametersMap.get("schema"),
            targetTypes=parametersMap.get("targetTypes"),
            customExpression=_expression(),
            selectUsing=select_using[1:-1] if from_code else select_using,
            boolTypeChecked="Boolean" in targetTypesList,
            strTypeChecked="String" in targetTypesList,
            intTypeChecked="Integer" in targetTypesList,
            shortTypeChecked="Short" in targetTypesList,
            byteTypeChecked="Byte" in targetTypesList,
            longTypeChecked="Long" in targetTypesList,
            floatTypeChecked="Float" in targetTypesList,
            doubleTypeChecked="Double" in targetTypesList,
            decimalTypeChecked="Decimal" in targetTypesList,
            binaryTypeChecked="Binary" in targetTypesList,
            dateTypeChecked="Date" in targetTypesList,
            timestampTypeChecked="Timestamp" in targetTypesList,
            structTypeChecked="Struct" in targetTypesList,
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("targetTypes", str(properties.targetTypes)),
                MacroParameter("customExpression", properties.customExpression),
                MacroParameter("selectUsing", properties.selectUsing),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        # Handle changes in the component's state and return the new state
        target_types = []
        if component.properties.boolTypeChecked:
            target_types.append("Boolean")
        if component.properties.strTypeChecked:
            target_types.append("String")
        if component.properties.intTypeChecked:
            target_types.append("Integer")
        if component.properties.shortTypeChecked:
            target_types.append("Short")
        if component.properties.byteTypeChecked:
            target_types.append("Byte")
        if component.properties.longTypeChecked:
            target_types.append("Long")
        if component.properties.floatTypeChecked:
            target_types.append("Float")
        if component.properties.doubleTypeChecked:
            target_types.append("Double")
        if component.properties.decimalTypeChecked:
            target_types.append("Decimal")
        if component.properties.binaryTypeChecked:
            target_types.append("Binary")
        if component.properties.dateTypeChecked:
            target_types.append("Date")
        if component.properties.timestampTypeChecked:
            target_types.append("Timestamp")
        if component.properties.structTypeChecked:
            target_types.append("Struct")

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
            targetTypes=json.dumps(target_types),
            relation_name=relation_name,
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:

        if self.props.selectUsing == "SELECT_FIELD_TYPES":
            dtypes_dict = dict(in0.dtypes)
            strTypeChecked      = self.props.strTypeChecked
            intTypeChecked      = self.props.intTypeChecked
            boolTypeChecked     = self.props.boolTypeChecked
            shortTypeChecked    = self.props.shortTypeChecked
            byteTypeChecked     = self.props.byteTypeChecked
            longTypeChecked     = self.props.longTypeChecked
            floatTypeChecked    = self.props.floatTypeChecked
            doubleTypeChecked   = self.props.doubleTypeChecked
            decimalTypeChecked  = self.props.decimalTypeChecked
            binaryTypeChecked   = self.props.binaryTypeChecked
            dateTypeChecked     = self.props.dateTypeChecked
            timestampTypeChecked= self.props.timestampTypeChecked
            structTypeChecked   = self.props.structTypeChecked

            type_mapping: SubstituteDisabled = [
                (strTypeChecked,       "string",    False),
                (intTypeChecked,       "int",       False),
                (boolTypeChecked,      "boolean",   False),
                (shortTypeChecked,     "smallint",  False),
                (byteTypeChecked,      "byte",      False),
                (longTypeChecked,      "bigint",    False),
                (floatTypeChecked,     "float",     False),
                (doubleTypeChecked,    "double",    False),
                (decimalTypeChecked,   "decimal",   True),   # substring
                (binaryTypeChecked,    "binary",    False),
                (dateTypeChecked,      "date",      False),
                (timestampTypeChecked, "timestamp", False),
                (structTypeChecked,    "struct",    True)    # substring
            ]

            enabled = [(dtype, partial) for flag, dtype, partial in type_mapping if flag]

            desired_cols = [
                col_name
                for col_name, col_dtype in dtypes_dict.items()
                for dtype, partial in enabled
                if (dtype in col_dtype if partial else col_dtype == dtype)
            ]

            if desired_cols:
                res = in0.select(*desired_cols)
            else:
                res = in0.select(lit(None).cast("string").alias("no_columns_matched"))

        else:
            schema_fields = json.loads(self.props.schema)
            columns_df: SubstituteDisabled = spark.createDataFrame(
                [(field["name"], field["dataType"], i) for i, field in enumerate(schema_fields)], 
                ["column_name", "column_type", "field_number"]
            )

            column_output_df: SubstituteDisabled = columns_df.withColumn("value", expr(self.props.customExpression)).filter(col("value") == lit(True))
            desired_cols: SubstituteDisabled = [ x[0] for x in column_output_df.collect()]
            if desired_cols:
                res = in0.select(*desired_cols)
            else:
                res = in0.select(lit(None).cast("string").alias("no_columns_matched"))
        return res
