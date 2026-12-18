import dataclasses
import json
import re

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession
from pyspark.sql.functions import *


class JSONParse(MacroSpec):
    name: str = "JSONParse"
    projectName: str = "prophecy_basics"
    category: str = "Parse"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class JSONParseProperties(MacroProperties):
        # properties for the component with default values
        columnName: str = ""
        relation_name: List[str] = field(default_factory=list)
        parsingMethod: str = "parseFromSampleRecord"
        sampleRecord: Optional[str] = None
        sampleSchema: Optional[str] = None
        # vertical flattening (Databricks only)
        schema: str = ""
        flatten_method: str = "horizontal_flatten"
        verticalColumnName: str = ""
        includeJsonColumn: bool = False
        verticalparsingMethod: str = "output_single_string_field"
        max_recurse_limit: str = ""

    VERTICAL_PARSING_METHODS = (
        "output_single_string_field",
        "output_datatype_specific_field",
        "output_unnest_json_field",
        "output_flatten_array",
    )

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

        sampleRecordTextJSON = (
            TextArea("Sample JSON record to parse schema from", 20)
            .bindProperty("sampleRecord")
            .bindPlaceholder(
                """{
  "root": {
    "person": {
      "id": 1,
      "name": {
        "first": "John",
        "last": "Doe"
      },
      "address": {
        "street": "Main St",
        "city": "Springfield",
        "zip": 12345
      }
    }
  }
}"""
            )
        )
        json_flatten_box = (
            SelectBox("Choose your flatten method")
            .bindProperty("flatten_method")
            .withStyle({"width": "100%"})
            .withDefault("")
            .addOption("Convert to struct JSON", "horizontal_flatten")
            .addOption("Flatten nested fields vertically ", "vertical_flatten")
        )

        recurse_limit_box = (
            TextBox("Enter the max recurse limit for vertical json flattening").bindPlaceholder("Default value is 100").bindProperty("max_recurse_limit")
        )

        verticalJsonParsingRadioGroup = (
            RadioGroup("")
            .addOption("Output Values into Single String Field", "output_single_string_field", description=
            "This option outputs 2 fields: JSON_Name(json key) and JSON_ValueString(json value)")
            .addOption("Output Values into Data Type Specific Fields", "output_datatype_specific_field",
                       description="This option outputs corresponding datatype 'value' of the JSON Object (key:value pair)")
            .addOption("Unnest JSON Field", "output_unnest_json_field",
                       description="This option allows to un-nest JSON objects. It goes only one level deeper into the JSON object")
            .addOption("Flatten Array", "output_flatten_array",
                       description="This option is applicable for columns that have array values only. It allows you to expand a JSON array column by removing the square brackets. It creates a separate row for each element separated by a comma and assigns an ID for each row")
            .setOptionType("button")
            .setVariant("medium")
            .setButtonStyle("solid")
            .bindProperty("verticalparsingMethod")
        )

        verticalFlattenLayout = (
            StepContainer()
            .addElement(
                Step()
                .addElement(
                    StackLayout(height="100%")
                    .addElement(
                        StepContainer()
                        .addElement(
                            Step()
                            .addElement(
                                StackLayout(height="100%")
                                .addElement(
                                    SchemaColumnsDropdown("Select JSON column", appearance = "default")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("verticalColumnName")
                                    .showErrorsFor("verticalColumnName")
                                )
                                .addElement(
                                    Checkbox("Include JSON column in output").bindProperty("includeJsonColumn")
                                )
                                .addElement(
                                    AlertBox(
                                        variant="success",
                                        _children=[
                                            Markdown(
                                                "A **`Record`** column numbers every output row (1, 2, 3, ...) and an **`index`** column holds the number of the input row it came from\n"
                                            )
                                        ]
                                    )
                                )
                            )
                        )
                    )
                    .addElement(StepContainer()
                    .addElement(
                        Step()
                        .addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Select JSON parsing method"))
                            .addElement(verticalJsonParsingRadioGroup)
                        )
                    )
                    )
                    .addElement(Condition().ifEqual(PropExpr("component.properties.verticalparsingMethod"), StringExpr("output_single_string_field")).then(recurse_limit_box))
                    .addElement(Condition().ifEqual(PropExpr("component.properties.verticalparsingMethod"), StringExpr("output_datatype_specific_field")).then(recurse_limit_box))
                )
            )
        )

        horizontalParseLayout = (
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
                        .then(sampleRecordTextJSON)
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
                                        "For the column processed using **`JSONParse`**, a new column is created with the suffix **`_parsed`**\n"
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
                    # Vertical flattening is Databricks-only: other adapters see only struct parsing
                    .addElement(Condition().ifEqual(PropExpr("$.sql.metainfo.providerType"), StringExpr("databricks")).then(json_flatten_box))
                    .addElement(
                        Condition()
                        .ifEqual(PropExpr("$.sql.metainfo.providerType"), StringExpr("databricks"))
                        .then(
                            Condition()
                            .ifEqual(PropExpr("component.properties.flatten_method"), StringExpr("vertical_flatten"))
                            .then(verticalFlattenLayout)
                            .otherwise(horizontalParseLayout)
                        )
                        .otherwise(horizontalParseLayout)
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
    def _input_field_names(cls, component: Component) -> Optional[List[str]]:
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
        if not isinstance(fields, list):
            return None
        return [field.get("name") for field in fields if isinstance(field, dict)]

    @staticmethod
    def _adds_parsed_column(props) -> bool:
        if props.parsingMethod == "parseFromSchema":
            return bool((props.sampleSchema or "").strip())
        return props.parsingMethod == "parseFromSampleRecord" and bool((props.sampleRecord or "").strip())

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(JSONParse, self).validate(context, component)

        if component.properties.flatten_method == "vertical_flatten":
            return diagnostics + self._validate_vertical(component)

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
            elif f"{column}_parsed" in field_names and self._adds_parsed_column(component.properties):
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
        #                 "Please provide a valid sample json record",
        #                 SeverityLevelEnum.Error,
        #             )
        #         )

        return diagnostics

    def _validate_vertical(self, component: Component) -> List[Diagnostic]:
        diagnostics = []
        props = component.properties
        field_names = self._input_field_names(component)

        if props.verticalColumnName is None or props.verticalColumnName == "":
            diagnostics.append(
                Diagnostic("component.properties.verticalColumnName", "Select a json column for the operation",
                           SeverityLevelEnum.Error))
        elif field_names is None:
            diagnostics.append(
                Diagnostic("component.properties.verticalColumnName", "Input schema is empty.", SeverityLevelEnum.Warning))
        elif props.verticalColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.verticalColumnName", f"Selected column {props.verticalColumnName} is not present in input schema.", SeverityLevelEnum.Error)
            )

        if props.verticalparsingMethod in ("output_single_string_field", "output_datatype_specific_field"):
            limit = props.max_recurse_limit or ""
            if limit != "" and not (limit.isdigit() and int(limit) >= 101):
                diagnostics.append(
                    Diagnostic("component.properties.max_recurse_limit", "Max recurse limit should be an integer greater than 100", SeverityLevelEnum.Error)
                )

        return diagnostics

    def _input_schema_json(self, component: Component) -> str:
        # Input column names/types, used to carry the non-JSON columns through vertical flattening
        try:
            schema = json.loads(str(component.ports.inputs[0].schema).replace("'", '"'))
            return json.dumps([{"name": f["name"], "dataType": f["dataType"]["type"]} for f in schema["fields"]])
        except Exception:
            return component.properties.schema

    def onChange(
        self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        # Handle changes in the newState's state and return the new state
        relation_name = self.get_relation_names(newState, context)
        newProperties = dataclasses.replace(
            newState.properties,
            relation_name=relation_name,
            schema=self._input_schema_json(newState),
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            if props.flatten_method == "vertical_flatten":
                description = f"JSON in {props.verticalColumnName} flattened into rows" if props.verticalColumnName else "Flattened JSON rows"
            else:
                description = f"JSON in {props.columnName} parsed into columns" if props.columnName else "Parsed JSON columns"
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
        return f"JSON in {column} parsed into {column}_parsed"

    def apply(self, props: JSONParseProperties) -> str:
        # You can now access self.relation_name here
        resolved_macro_name = f"{self.projectName}.{self.name}"

        if props.flatten_method == "vertical_flatten":
            return self._apply_vertical(props, resolved_macro_name)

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

    def _apply_vertical(self, props: JSONParseProperties, resolved_macro_name: str) -> str:
        js_col_name = props.verticalColumnName
        schema_columns = [js["name"] for js in json.loads(props.schema)] if props.schema else []
        # Input columns carried through to the output; the JSON column only when "Include JSON column in output" is checked
        remaining_cols = ", ".join(col for col in schema_columns if props.includeJsonColumn or col != js_col_name)

        arguments = [
            str(props.relation_name),
            "'" + js_col_name + "'",
            "'" + props.verticalparsingMethod + "'",
            "''",
            "''",
            # Vertical-only arguments are passed by name so they reach the right parameter
            # even if the macro's optional arguments are added, removed or reordered.
            # The limit box is only shown (and validated) for these two methods, so a stale value isn't sent for the others.
            "max_recurse_limit='" + ((props.max_recurse_limit or "").strip() if props.verticalparsingMethod in ("output_single_string_field", "output_datatype_specific_field") else "") + "'",
            "remaining_cols='" + remaining_cols + "'",
        ]
        if props.verticalparsingMethod in ("output_unnest_json_field", "output_flatten_array"):
            arguments.append("max_depth=1")
        params = ",".join(arguments)
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        parametersMap = self.convertToParameterMap(properties.parameters)
        print(f"The name of the parametersMap is {parametersMap}")

        def get(name, default=""):
            value = parametersMap.get(name)
            return default if value is None else value.lstrip("'").rstrip("'")

        columnName = get('columnName')
        parsingMethod = get('parsingMethod')
        # Vertical flattening reuses the columnName/parsingMethod macro arguments; when the
        # stored flatten_method is missing (e.g. reopened from code), infer it from the method.
        flatten_method = get('flatten_method') or (
            "vertical_flatten" if parsingMethod in self.VERTICAL_PARSING_METHODS else "horizontal_flatten"
        )
        is_vertical_call = parsingMethod in self.VERTICAL_PARSING_METHODS

        # Stored value when the gem was saved; reopened from code, the JSON column is included
        # exactly when it is one of the carried-through remaining_cols
        include_json = get('includeJsonColumn')
        if include_json:
            includeJsonColumn = include_json.lower() == "true"
        else:
            carried = [c.strip() for c in get('remaining_cols').split(",") if c.strip()]
            includeJsonColumn = is_vertical_call and columnName in carried

        return JSONParse.JSONParseProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            columnName="" if is_vertical_call else columnName,
            parsingMethod="parseFromSampleRecord" if is_vertical_call else parsingMethod,
            sampleRecord=get('sampleRecord'),
            sampleSchema=get('sampleSchema'),
            schema=get('schema'),
            flatten_method=flatten_method,
            verticalColumnName=get('verticalColumnName') or (columnName if is_vertical_call else ""),
            includeJsonColumn=includeJsonColumn,
            verticalparsingMethod=get('verticalparsingMethod') or (parsingMethod if is_vertical_call else "output_single_string_field"),
            max_recurse_limit=get('max_recurse_limit'),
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
                MacroParameter("schema", properties.schema),
                MacroParameter("flatten_method", properties.flatten_method),
                MacroParameter("verticalColumnName", properties.verticalColumnName),
                MacroParameter("includeJsonColumn", str(properties.includeJsonColumn).lower()),
                MacroParameter("verticalparsingMethod", properties.verticalparsingMethod),
                MacroParameter("max_recurse_limit", properties.max_recurse_limit),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        relation_name = self.get_relation_names(component, context)
        newProperties = dataclasses.replace(
            component.properties,
            relation_name=relation_name,
            schema=self._input_schema_json(component),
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
                    f"from_json({quoted_col}, '{schema_str}') as {alias_col}"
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
                    f"from_json({quoted_col}, schema_of_json(\"{sample_str_escaped}\")) as {alias_col}"
                )
        else:
            res = in0

        return res