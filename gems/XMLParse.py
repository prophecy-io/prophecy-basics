import ast
import dataclasses
import json
import re

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession
from pyspark.sql.functions import *


class XMLParse(MacroSpec):
    name: str = "XMLParse"
    projectName: str = "prophecy_basics"
    category: str = "Parse"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged,
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class XMLParseProperties(MacroProperties):
        # properties for the component with default values
        columnName: str = ""
        relation_name: List[str] = field(default_factory=list)
        parsingMethod: str = "parseFromSampleRecord"
        sampleRecord: Optional[str] = None
        sampleSchema: Optional[str] = None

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
        methodRadioGroup = (
            RadioGroup("Parsing method")
            .addOption(
                "Parse from sample record",
                "parseFromSampleRecord",
                description=("Provide a sample record to parse the schema from"),
            )
            .addOption(
                "Parse from schema",
                "parseFromSchema",
                description="Provide sample schema in SQL struct format to parse the data with",
            )
            .setOptionType("button")
            .setVariant("medium")
            .setButtonStyle("solid")
            .bindProperty("parsingMethod")
        )

        sampleRecordTextXML = (
            TextArea("Sample XML record to parse schema from", 20)
            .bindProperty("sampleRecord")
            .bindPlaceholder(
                """<root>
  <person>
    <id>1</id>
    <name>
      <first>John</first>
      <last>Doe</last>
    </name>
    <address>
      <street>Main St</street>
      <city>Springfield</city>
      <zip>12345</zip>
    </address>
  </person>
</root>"""
            )
        )
        return Dialog("ColumnParser").addElement(
            Condition()
            .ifEqual(PropExpr("$.sql.metainfo.providerType"), StringExpr("snowflake"))
            .then(
                ColumnsLayout(gap="1rem", height="100%")
                .addColumn(
                    Ports(),
                    "content"
                )
                .addColumn(
                    StackLayout(height="100%")
                        .addElement(
                            StepContainer()
                            .addElement(
                                Step()
                                .addElement(
                                    StackLayout(height="100%")
                                    .addElement(
                                        SchemaColumnsDropdown("Select columns to parse",
                                                                appearance="minimal")
                                        .bindSchema("component.ports.inputs[0].schema")
                                        .bindProperty("columnName")
                                        .showErrorsFor("columnName")
                                    )
                                )
                            )
                        )
                        .addElement(
                            AlertBox(
                                variant="success",
                                _children=[
                                    Markdown(
                                        "For the column processed using **`XMLParse`**, a new column is created with the suffix **`_parsed`**\n"
                                    )
                                ]
                            )
                        )
                )
            )
            .otherwise(
                ColumnsLayout(gap="1rem", height="100%")
                .addColumn(Ports(), "content")
                .addColumn(
                    StackLayout(height="100%")
                    .addElement(TitleElement("Select Column to Parse"))
                    .addElement(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%").addElement(
                                    SchemaColumnsDropdown("", appearance="minimal")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("columnName")
                                    .showErrorsFor("columnName")
                                )
                            )
                        )
                    )
                    .addElement(methodRadioGroup)
                    .addElement(
                        Condition()
                        .ifEqual(
                            PropExpr("component.properties.parsingMethod"),
                            StringExpr("parseFromSampleRecord"),
                        )
                        .then(sampleRecordTextXML)
                    )
                    .addElement(
                        Condition()
                        .ifEqual(
                            PropExpr("component.properties.parsingMethod"),
                            StringExpr("parseFromSchema"),
                        )
                        .then(
                            TextArea("Schema struct to parse the column", 20)
                            .bindProperty("sampleSchema")
                            .bindPlaceholder(
                                """STRUCT<
  root: STRUCT<
    person: STRUCT<
      id: INT,
      name: STRUCT<
        first: STRING,
        last: STRING
      >,
      address: STRUCT<
        street: STRING,
        city: STRING,
        zip: INT
      >
    >
  >
>"""
                            )
                        )
                    ),
                    "1fr",
                )
            )
        )

    @staticmethod
    def _is_empty_schema(schema) -> bool:
        # A schema is None or "" until the upstream schema has been inferred
        return schema is None or (isinstance(schema, str) and not schema.strip())

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(XMLParse, self).validate(context, component)

        if (
            component.properties.columnName is None
            or component.properties.columnName == ""
        ):
            diagnostics.append(
                Diagnostic(
                    "component.properties.columnName",
                    "Please select a column for the operation",
                    SeverityLevelEnum.Error,
                )
            )
        elif self._is_empty_schema(component.ports.inputs[0].schema):
            diagnostics.append(
                Diagnostic(
                    "component.properties.columnName",
                    "Input schema is empty.",
                    SeverityLevelEnum.Warning,
                )
            )
        else:
            # Extract all column names from the schema
            input_schema = component.ports.inputs[0].schema
            schema_fields = (
                json.loads(input_schema) if isinstance(input_schema, str) else input_schema
            )
            field_names = [field["name"] for field in schema_fields["fields"]]
            if component.properties.columnName not in field_names:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.columnName",
                        f"Selected column {component.properties.columnName} is not present in input schema.",
                        SeverityLevelEnum.Error,
                    )
                )

        # TODO: Removed null check validation as writing snowflake specific validation code is not possible in the current macro framework
        # ParseFromSchema and ParseFromSampleRecord are not applicable for snowflake

        if component.properties.parsingMethod == "parseFromSchema":
            if (
                component.properties.sampleSchema is None
                or component.properties.sampleSchema == ""
            ):
                diagnostics.append(
                    Diagnostic(
                        "component.properties.sampleSchema",
                        "Please provide a valid SQL struct schema",
                        SeverityLevelEnum.Error,
                    )
                )
        # TODO: Removed null check validation as writing snowflake specific validation code is not possible in the current macro framework
        # if component.properties.parsingMethod == "parseFromSampleRecord":
        #     if (
        #         component.properties.sampleRecord is None
        #         or component.properties.sampleRecord == ""
        #     ):
        #         diagnostics.append(
        #             Diagnostic(
        #                 "component.properties.sampleRecord",
        #                 "Please provide a valid sample xml record",
        #                 SeverityLevelEnum.Error,
        #             )
        #         )

        return diagnostics

    def onChange(
        self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        # Handle changes in the newState's state and return the new state
        relation_name = self.get_relation_names(newState, context)
        newProperties = dataclasses.replace(
            newState.properties,
            relation_name=relation_name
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
                    icon=PortIconEnum.ColumnsC,
                    incomingAliases=list(props.relation_name or []),
                )
                for port in component.ports.outputs
            ]
            return component.bindPorts(dataclasses.replace(component.ports, outputs=outputs))
        except (AttributeError, NameError, TypeError):
            return component

    @staticmethod
    def _description(props) -> str:
        # Follows the macro: with no column, parsing off, or the sample it parses from left empty,
        # it returns its input unchanged; otherwise it adds one column, <column>_parsed
        column = (props.columnName or "").strip()
        if not column:
            return "No column selected, rows pass through unchanged"
        method = (props.parsingMethod or "").strip()
        if method in ("", "none"):
            return "Parsing is off, rows pass through unchanged"
        if method == "parseFromSampleRecord" and not (props.sampleRecord or "").strip():
            return f"No sample record, {column} is not parsed"
        if method == "parseFromSchema" and not (props.sampleSchema or "").strip():
            return f"No schema, {column} is not parsed"
        return f"XML in {column} parsed into {column}_parsed"

    @staticmethod
    def _quoted_literal(value) -> str:
        # Single-quoted literal with backslash escapes: the same syntax in Jinja and in Spark SQL
        return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"

    @staticmethod
    def _decode_literal(raw: str) -> str:
        if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in "'\"":
            try:
                decoded = ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                return raw
            if isinstance(decoded, str):
                return decoded
        return raw

    @staticmethod
    def _decode_relation_names(raw):
        try:
            names = ast.literal_eval(raw)
            if isinstance(names, list):
                return names
        except (ValueError, SyntaxError):
            pass
        return json.loads(raw.replace("'", '"'))

    def apply(self, props: XMLParseProperties) -> str:
        resolved_macro_name = f"{self.projectName}.{self.name}"

        sampleRecord: str = props.sampleRecord if props.sampleRecord is not None else ""
        sampleSchema: str = props.sampleSchema if props.sampleSchema is not None else ""

        arguments = [
            str(props.relation_name),
            self._quoted_literal(props.columnName),
            self._quoted_literal(props.parsingMethod),
            self._quoted_literal(sampleRecord),
            self._quoted_literal(sampleSchema),
        ]
        params = ",".join([param for param in arguments])
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        parametersMap = self.convertToParameterMap(properties.parameters)

        def get(name, default=""):
            value = parametersMap.get(name)
            return default if value is None else self._decode_literal(value)

        return XMLParse.XMLParseProperties(
            relation_name=self._decode_relation_names(parametersMap.get('relation_name') or "[]"),
            columnName=get('columnName'),
            parsingMethod=get('parsingMethod', "parseFromSampleRecord"),
            sampleRecord=get('sampleRecord'),
            sampleSchema=get('sampleSchema'),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("columnName", properties.columnName),
                MacroParameter("parsingMethod", properties.parsingMethod),
                MacroParameter("sampleRecord", properties.sampleRecord),
                MacroParameter("sampleSchema", properties.sampleSchema),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        relation_name = self.get_relation_names(component, context)
        newProperties = dataclasses.replace(
            component.properties,
            relation_name=relation_name
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        if self.props.parsingMethod == "parseFromSchema":
            if not self.props.sampleSchema or self.props.sampleSchema == "":
                res = in0
            else:
                schema_str = self._quoted_literal(self.props.sampleSchema.replace("\n", " ").strip())
                quoted_col = f"`{self.props.columnName}`"
                alias_col = f"`{self.props.columnName}_parsed`"
                res = in0.selectExpr(
                    "*",
                    f"from_xml({quoted_col}, {schema_str}) as {alias_col}"
                )

        elif self.props.parsingMethod == "parseFromSampleRecord":
            if not self.props.sampleRecord or self.props.sampleRecord == "":
                res = in0
            else:
                import re
                # Replace newlines and normalize whitespace
                sample_str = self.props.sampleRecord.replace("\n", " ").strip()
                sample_str = re.sub(r'\s+', ' ', sample_str)
                # Escape backslashes first, then double quotes
                sample_str_escaped = sample_str.replace("\\", "\\\\").replace('"', '\\"')
                
                quoted_col = f"`{self.props.columnName}`"
                alias_col = f"`{self.props.columnName}_parsed`"
                res = in0.selectExpr(
                    "*",
                    f"from_xml({quoted_col}, schema_of_xml(\"{sample_str_escaped}\")) as {alias_col}"
                )
        else:
            res = in0

        return res
