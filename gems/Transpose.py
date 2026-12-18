import ast
import dataclasses
import json
import re
from dataclasses import dataclass

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class Transpose(MacroSpec):
    name: str = "Transpose"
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
    class TransposeProperties(MacroProperties):
        # properties for the component with default values
        schema: str = ""
        relation_name: List[str] = field(default_factory=list)
        keyColumns: Optional[List[str]] = field(default_factory=list)
        dataColumns: Optional[List[str]] = field(default_factory=list)
        customNames: bool = False
        nameColumn: str = "Name"
        valueColumn: str = "Value"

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
    def _parse_port_schema(schema) -> dict:
        raw = str(schema)
        try:
            return json.loads(raw.replace("'", '"'))
        except json.JSONDecodeError:
            return ast.literal_eval(raw)

    @staticmethod
    def _macro_list_arg(values) -> str:
        if values and any("'" in str(v) for v in values):
            return json.dumps(values)
        return str(values)

    @staticmethod
    def _loads_column_list(raw: str) -> list:
        if not raw:
            return []
        try:
            return json.loads(raw.replace("'", '"'))
        except json.JSONDecodeError:
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                return ast.literal_eval(raw)

    @staticmethod
    def _is_empty_schema(schema) -> bool:
        # A schema is None or "" until the upstream schema has been inferred
        return schema is None or (isinstance(schema, str) and not schema.strip())

    def dialog(self) -> Dialog:
        # Define the UI dialog structure for the component
        return Dialog("Transpose").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height=("100%"))
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(
                                SchemaColumnsDropdown(
                                    "Key Columns", appearance="minimal"
                                )
                                .withMultipleSelection()
                                .bindSchema("component.ports.inputs[0].schema")
                                .bindProperty("keyColumns")
                                .showErrorsFor("keyColumns")
                            )
                            .addElement(
                                SchemaColumnsDropdown(
                                    "Data Columns", appearance="minimal"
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
                    Checkbox(
                        "Use custom output column names for Name & Value pairs"
                    ).bindProperty("customNames")
                )
                .addElement(
                    Condition()
                    .ifEqual(
                        PropExpr("component.properties.customNames"),
                        BooleanExpr(True),
                    )
                    .then(
                        StepContainer().addElement(
                            Step().addElement(
                                ColumnsLayout(gap="1rem", height="100%")
                                .addColumn(
                                    TextBox(
                                        "Name Column", placeholder="Name"
                                    ).bindProperty("nameColumn"),
                                    "1fr",
                                )
                                .addColumn(
                                    TextBox(
                                        "Value Column", placeholder="Value"
                                    ).bindProperty("valueColumn"),
                                    "1fr",
                                )
                            )
                        )
                    )
                )
                .addElement(
                    AlertBox(
                        variant="success",
                        _children=[
                            Markdown(
                                "* **Key Columns** : Columns that act as **identifiers** for each row. These remain as-is during the transpose. Think of them like primary keys or grouping fields (e.g., `id`, `country`, `date`).\n"
                                "* **Data Columns** : Columns that you want to **pivot into Name/Value pairs**. Each of these becomes a row in the transposed output.\n\n"
                                "Let's understand from a simple example.\n\n"
                                "**Input:**\n\n"
                                "| id | country | sales | cost |\n"
                                "|----|---------|-------|------|\n"
                                "| 1  | USA     | 100   | 50   |\n\n"
                                "**Transposed:** (with key columns = `id`, `country` and data columns = `sales`, `cost`)\n\n"
                                "| id | country | Name  | Value |\n"
                                "|----|---------|-------|-------|\n"
                                "| 1  | USA     | sales | 100   |\n"
                                "| 1  | USA     | cost  | 50    |"
                            )
                        ],
                    )
                ),
                "5fr",
            )
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(Transpose, self).validate(context, component)

        if not component.properties.dataColumns:
            diagnostics.append(
                Diagnostic(
                    "properties.dataColumns",
                    f"Data columns can't be empty.",
                    SeverityLevelEnum.Error,
                )
            )

        nameColumn = component.properties.nameColumn
        valueColumn = component.properties.valueColumn
        nameEmpty = component.properties.customNames and not nameColumn.strip()
        valueEmpty = component.properties.customNames and not valueColumn.strip()

        if nameEmpty:
            diagnostics.append(
                Diagnostic(
                    "properties.nameColumn",
                    f"Name column can't be empty.",
                    SeverityLevelEnum.Error,
                )
            )

        if valueEmpty:
            diagnostics.append(
                Diagnostic(
                    "properties.valueColumn",
                    f"Value column can't be empty.",
                    SeverityLevelEnum.Error,
                )
            )

        keyColumnsLower = {key.lower() for key in component.properties.keyColumns or []}
        if not nameEmpty and nameColumn.lower() in keyColumnsLower:
            diagnostics.append(
                Diagnostic(
                    "properties.nameColumn",
                    f"Name column '{nameColumn}' has the same name as a key column. Choose a different name.",
                    SeverityLevelEnum.Error,
                )
            )

        if not valueEmpty and valueColumn.lower() in keyColumnsLower:
            diagnostics.append(
                Diagnostic(
                    "properties.valueColumn",
                    f"Value column '{valueColumn}' has the same name as a key column. Choose a different name.",
                    SeverityLevelEnum.Error,
                )
            )

        if not nameEmpty and not valueEmpty and nameColumn.lower() == valueColumn.lower():
            diagnostics.append(
                Diagnostic(
                    "properties.valueColumn",
                    f"Name and value columns can't both be '{valueColumn}'. Choose different names.",
                    SeverityLevelEnum.Error,
                )
            )

        if self._is_empty_schema(component.ports.inputs[0].schema):
            if component.properties.dataColumns or component.properties.keyColumns:
                diagnostics.append(
                    Diagnostic(
                        "properties.dataColumns",
                        "Input schema is empty.",
                        SeverityLevelEnum.Warning,
                    )
                )
            return diagnostics

        schemaFields = self._parse_port_schema(component.ports.inputs[0].schema)
        fieldsArray = [field["name"].upper() for field in schemaFields["fields"]]
        missingDataColumns = []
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

        missingKeyColumns = []
        for col in component.properties.keyColumns:
            if col.upper() not in fieldsArray:
                missingKeyColumns.append(col)

        if missingKeyColumns:
            diagnostics.append(
                Diagnostic(
                    "properties.keyColumns",
                    f"Key columns {missingKeyColumns} are not present in input schema.",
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
        schema = self._parse_port_schema(newState.ports.inputs[0].schema)
        fields_array = [
            {"name": field["name"], "dataType": field["dataType"]["type"]}
            for field in schema["fields"]
        ]
        relation_name = self.get_relation_names(newState, context)

        props = newState.properties
        customNames = props.customNames
        nameColumn, valueColumn = props.nameColumn, props.valueColumn
        activeToInactive = oldState.properties.customNames and not props.customNames
        if activeToInactive:
            nameColumn, valueColumn = "Name", "Value"
        elif (nameColumn, valueColumn) != ("Name", "Value"):
            # Code passing custom names with customNames=false: keep the names, tick the box
            customNames = True

        newProperties = dataclasses.replace(
            props,
            schema=json.dumps(fields_array),
            customNames=customNames,
            nameColumn=nameColumn,
            valueColumn=valueColumn,
            relation_name=relation_name,
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = f"{len(props.dataColumns)} columns turned into rows" if props.dataColumns else "Columns turned into rows"
            if props.keyColumns:
                description += f", keyed by {self._names(props.keyColumns)}"
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.RowsC,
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

    def apply(self, props: TransposeProperties) -> str:

        if self._is_empty_schema(props.schema):
            raise ValueError(f"{self.name}: input schema is empty")
        allColumnNames = [field["name"] for field in json.loads(props.schema)]

        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        arguments = [
            str(props.relation_name),
            self._macro_list_arg(props.keyColumns),
            self._macro_list_arg(props.dataColumns),
            "'" + props.nameColumn + "'",
            "'" + props.valueColumn + "'",
            str(allColumnNames),
            str(props.customNames).lower(),
        ]

        params = ",".join([param for param in arguments])
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:

        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        return Transpose.TransposeProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            schema=parametersMap.get("schema"),
            nameColumn=parametersMap.get("nameColumn").lstrip("'").rstrip("'"),
            valueColumn=parametersMap.get("valueColumn").lstrip("'").rstrip("'"),
            keyColumns=self._loads_column_list(parametersMap.get("keyColumns")),
            dataColumns=self._loads_column_list(parametersMap.get("dataColumns")),
            customNames=parametersMap.get("customNames").lower()
            == "true",
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("nameColumn", str(properties.nameColumn)),
                MacroParameter("valueColumn", str(properties.valueColumn)),
                MacroParameter("keyColumns", json.dumps(properties.keyColumns)),
                MacroParameter("dataColumns", json.dumps(properties.dataColumns)),
                MacroParameter(
                    "customNames",
                    str(properties.customNames).lower(),
                ),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        if self._is_empty_schema(component.ports.inputs[0].schema):
            raise ValueError(f"{self.name}: input schema is empty")
        schema = self._parse_port_schema(component.ports.inputs[0].schema)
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
