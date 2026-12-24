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

    @classmethod
    def _input_schema_fields(cls, component: Component) -> Optional[list]:
        if not component.ports.inputs:
            return None
        schema = component.ports.inputs[0].schema
        if cls._is_empty_schema(schema):
            return None
        if isinstance(schema, str):
            try:
                schema = json.loads(schema)
            except ValueError:
                return None
        fields = schema.get("fields") if isinstance(schema, dict) else None
        return fields if isinstance(fields, list) else None

    @classmethod
    def _input_field_names(cls, component: Component) -> Optional[List[str]]:
        fields = cls._input_schema_fields(component)
        if fields is None:
            return None
        return [field.get("name") for field in fields if isinstance(field, dict)]

    _NON_TEXT_TYPES = (
        "int", "integer", "long", "bigint", "smallint", "tinyint", "short", "byte", "double", "float", "real",
        "decimal", "numeric", "number", "boolean", "date", "timestamp", "binary", "array", "map", "struct",
    )

    @classmethod
    def _is_non_text_column(cls, component: Component, column: str) -> bool:
        for field in cls._input_schema_fields(component):
            if isinstance(field, dict) and field.get("name") == column:
                type_name = field.get("type")
                if not isinstance(type_name, str):
                    data_type = field.get("dataType")
                    type_name = data_type.get("type") if isinstance(data_type, dict) else data_type
                if isinstance(type_name, str):
                    return type_name.lower().startswith(cls._NON_TEXT_TYPES)
        return False

    @staticmethod
    def _adds_parsed_column(props) -> bool:
        if props.parsingMethod == "parseFromSchema":
            return bool((props.sampleSchema or "").strip())
        return props.parsingMethod == "parseFromSampleRecord" and bool((props.sampleRecord or "").strip())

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
        else:
            field_names = self._input_field_names(component)
            column = component.properties.columnName
            if field_names is None:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.columnName",
                        "Input schema is empty.",
                        SeverityLevelEnum.Warning,
                    )
                )
            elif column not in field_names:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.columnName",
                        f"Selected column {column} is not present in input schema.",
                        SeverityLevelEnum.Error,
                    )
                )
            else:
                if self._is_non_text_column(component, column):
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.columnName",
                            f"Column {column} is not a text column; XML can only be parsed from text.",
                            SeverityLevelEnum.Warning,
                        )
                    )
                if f"{column}_parsed" in field_names and self._adds_parsed_column(component.properties):
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.columnName",
                            f"The input already has a column named {column}_parsed, so the output will have two columns with that name. Rename or drop it before this step.",
                            SeverityLevelEnum.Warning,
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

    def apply(self, props: XMLParseProperties) -> str:
        # You can now access self.relation_name here
        resolved_macro_name = f"{self.projectName}.{self.name}"

        # Get the Single Table Name
        sampleRecord: str = props.sampleRecord if props.sampleRecord is not None else ""
        sampleSchema: str = props.sampleSchema if props.sampleSchema is not None else ""

        arguments = [
            str(props.relation_name),
            "'" + props.columnName + "'",
            "'" + props.parsingMethod + "'",
            "'" + sampleRecord + "'",
            "'" + sampleSchema + "'",
        ]
        params = ",".join([param for param in arguments])
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        parametersMap = self.convertToParameterMap(properties.parameters)
        print(f"The name of the parametersMap is {parametersMap}")
        return XMLParse.XMLParseProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            columnName=parametersMap.get('columnName').lstrip("'").rstrip("'"),
            parsingMethod=parametersMap.get('parsingMethod').lstrip("'").rstrip("'"),
            sampleRecord=parametersMap.get("sampleRecord").lstrip("'").rstrip("'"),
            sampleSchema=parametersMap.get("sampleSchema").lstrip("'").rstrip("'"),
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
                schema_str = self.props.sampleSchema.replace("\n", " ").strip()
                quoted_col = f"`{self.props.columnName}`"
                alias_col = f"`{self.props.columnName}_parsed`"
                res = in0.selectExpr(
                    "*",
                    f"from_xml({quoted_col}, '{schema_str}') as {alias_col}"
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
