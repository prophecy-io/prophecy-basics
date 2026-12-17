import ast
import dataclasses
import json
import re
from dataclasses import dataclass

from jinja2 import Environment, TemplateSyntaxError, nodes

from prophecy.cb.server.base.ComponentBuilderBase import SubstituteDisabled
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *

from pyspark.sql import DataFrame, SparkSession, Column
from pyspark.sql.functions import expr, col


class MultiColumnRename(MacroSpec):
    name: str = "MultiColumnRename"
    projectName: str = "prophecy_basics"
    category: str = "Prepare"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = True

    # Register choices here so the dropdown and property loader stay in sync.
    RENAME_METHODS = {
        "editPrefixSuffix": "Edit prefix/suffix",
        "advancedRename": "Advanced rename",
    }

    @dataclass(frozen=True)
    class MultiColumnRenameProperties(MacroProperties):
        # properties for the component with default values
        schema: str = ""
        # Column names, or one config reference (`{{ var('x') }}`) as a string or a one-item list.
        # Keep List[str]: the backend's gem parser fails on Union and other complex types
        columnNames: List[str] = field(default_factory=list)
        renameMethod: str = ""
        editType: str = ""
        editWith: str = ""
        suffix: str = ""
        customExpression: str = ""
        relation_name: List[str] = field(default_factory=list)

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
    def _columns_config_supported() -> bool:
        # Config in the column dropdown is supported from CBP 1.8.86
        return hasattr(SchemaColumnsDropdown, "withAllowConfig")

    @staticmethod
    def _columns_config(columnNames):
        # The config reference in columnNames, if there is one. The backend wraps the form's
        # string into a one-item list before it calls the gem
        value = columnNames[0] if isinstance(columnNames, list) and len(columnNames) == 1 else columnNames
        value = value.strip() if isinstance(value, str) else ""
        return value if value.startswith("{{") and value.endswith("}}") else None

    def _stored_columns(self, columnNames):
        # The form shows a config only when it is a string
        config = self._columns_config(columnNames)
        if config is None:
            return columnNames
        return config if self._columns_config_supported() else [config]

    def dialog(self) -> Dialog:
        horizontalDivider = HorizontalDivider()
        columnNames = SchemaColumnsDropdown("", appearance="minimal").withMultipleSelection()
        if self._columns_config_supported():
            columnNames = columnNames.withAllowConfig()
        renameMethod = SelectBox("").bindProperty("renameMethod")
        for value, label in self.RENAME_METHODS.items():
            renameMethod = renameMethod.addOption(label, value)

        dialog = Dialog("MultiColumnRename").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height="100%")
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Select columns to rename"))
                            .addElement(
                                columnNames
                                .bindSchema("component.ports.inputs[0].schema")
                                .bindProperty("columnNames")
                            )
                        )
                    )
                )
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Rename method"))
                            .addElement(
                                ColumnsLayout(gap="1rem", height="100%")
                                .addColumn(renameMethod, "1fr")
                                .addColumn(
                                    StackLayout(height="100%").addElement(
                                        Condition()
                                        .ifEqual(
                                            PropExpr(
                                                "component.properties.renameMethod"
                                            ),
                                            StringExpr("editPrefixSuffix"),
                                        )
                                        .then(
                                            ColumnsLayout(gap="1rem", height="100%")
                                            .addColumn(
                                                SelectBox("")
                                                .withAllowConfig()
                                                .addOption("Prefix", "Prefix")
                                                .addOption("Suffix", "Suffix")
                                                .bindProperty("editType")
                                            )
                                            .addColumn(
                                                TextBox("")
                                                .bindPlaceholder("NEW_")
                                                .bindProperty("editWith")
                                            )
                                            .addColumn()
                                        )
                                    ),
                                    "3fr",
                                )
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr("component.properties.renameMethod"),
                                    StringExpr("advancedRename"),
                                )
                                .then(
                                    ColumnsLayout(
                                        gap=("1rem"), height=("100%")
                                    ).addColumn(
                                        StackLayout(height="100%").addElement(
                                            ExpressionBox(language="sql")
                                            .bindPlaceholder(
                                                "Write sql expression considering `column_name` as column name string literal. Example:\n For column name: upper(column_name)"
                                            )
                                            .withGroupBuilder(
                                                GroupBuilderType.EXPRESSION
                                            )
                                            .withUnsupportedExpressionBuilderTypes(
                                                [
                                                    ExpressionBuilderType.INCREMENTAL_EXPRESSION
                                                ]
                                            )
                                            .bindProperty("customExpression")
                                        )
                                    )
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
                                "**In Advanced rename, use column_name to refer to the column’s name** \n\n"
                                "* **column_name** : Use **column_name** as a placeholder in your expression—it will automatically apply the logic to each selected column in the table. \n\n"
                                "Let's understand from a simple example \n\n"
                                "**Input:**\n\n"
                                "| id | country | first_name | age |\n"
                                "|----|---------|------------|------|\n"
                                "| 1  | usa     | John       | 50   |\n\n"
                                "➤ **Example of column_name**\n"
                                "✔ Selected columns to rename are **country, first_name**\n"
                                "✔ Expression: **concat(column_name,'_new')** \n\n"
                                "**Output:**\n\n"
                                "| id | country_new | first_name_new | age |\n"
                                "|----|-------------|----------------|------|\n"
                                "| 1  | usa         | John           | 50   |\n\n"
                            )
                        ],
                    )
                )
            )
        )
        return dialog

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(MultiColumnRename, self).validate(context, component)
        props = component.properties

        def error(path, message):
            diagnostics.append(Diagnostic(f"component.properties.{path}", message, SeverityLevelEnum.Error))

        if len(props.columnNames) == 0:
            error("columnNames", "Choose at least one column to rename.")

        if len(props.renameMethod) == 0:
            error("renameMethod", "Choose a rename method.")

        if props.renameMethod == "editPrefixSuffix":
            if not props.editType.strip():
                error("editType", "Choose Prefix or Suffix.")
            if not props.editWith.strip():
                error("editWith", "Enter the text to add to the column names.")

        if props.renameMethod == "advancedRename" and not props.customExpression.strip():
            error("customExpression", "Enter an expression that uses column_name, for example concat(column_name, '_new').")

        if len(component.properties.columnNames) > 0 and self._is_empty_schema(component.properties.schema):
            diagnostics.append(
                Diagnostic(
                    "component.properties.columnNames",
                    "Input schema is empty.",
                    SeverityLevelEnum.Warning,
                )
            )
        # A config reference names its columns only once dbt renders it
        elif len(component.properties.columnNames) > 0 and self._columns_config(component.properties.columnNames) is None:
            schema_cols_lower = set(col["name"].lower() for col in json.loads(component.properties.schema))

            missingKeyColumns = [
                col
                for col in component.properties.columnNames
                if col.lower() not in schema_cols_lower
            ]
            
            if missingKeyColumns:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.columnNames",
                        f"Selected columns {missingKeyColumns} are not present in input schema.",
                        SeverityLevelEnum.Error,
                    )
                )
            else:
                duplicates = self._duplicate_names(props)
                if duplicates:
                    error(
                        "editWith",
                        f"Renaming would create duplicate column names: {', '.join(duplicates)}. "
                        "Change the prefix or suffix, or deselect a column.",
                    )

        return diagnostics

    @staticmethod
    def _duplicate_names(props) -> List[str]:
        if (props.renameMethod != "editPrefixSuffix" or props.editType not in ("Prefix", "Suffix")
                or not props.editWith.strip()):
            return []
        schema = [column["name"] for column in json.loads(props.schema)]
        renamed = {}
        for selected in props.columnNames:
            matches = [i for i, name in enumerate(schema) if name == selected] or \
                [i for i, name in enumerate(schema) if name.lower() == selected.lower()]
            if matches:
                renamed[matches[0]] = (props.editWith + selected if props.editType == "Prefix"
                                       else selected + props.editWith)
        names = [renamed.get(i, name).lower() for i, name in enumerate(schema)]
        return list(dict.fromkeys(name for name in names if names.count(name) > 1))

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
            columnNames=self._stored_columns(newState.properties.columnNames),
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = f"Renamed columns: {self._names(props.columnNames)}" if props.columnNames else "Renames selected columns"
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
        items = [items] if isinstance(items, str) else items
        items = [str(i) for i in (items or []) if str(i).strip()]
        return ", ".join(items[:3]) + (f" +{len(items) - 3} more" if len(items) > 3 else "")

    def apply(self, props: MultiColumnRenameProperties) -> str:

        # Get existing column names
        if self._is_empty_schema(props.schema):
            raise ValueError(f"{self.name}: input schema is empty")
        allColumnNames = [field["name"] for field in json.loads(props.schema)]

        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        def config_arg(value):
            # A `{{ var('x') }}` config reference goes into the macro call as the expression var('x')
            if isinstance(value, str) and "{{" in value:
                return value.replace("{{", "").replace("}}", "").strip()

        arguments = [
            str(props.relation_name),
            config_arg(self._columns_config(props.columnNames)) or str(props.columnNames),
            "'" + str(props.renameMethod) + "'",
            str(allColumnNames),
            config_arg(props.editType) or "'" + str(props.editType) + "'",
            "'" + str(props.editWith) + "'",
            json.dumps(str(props.customExpression), ensure_ascii=False),
            ]
        params = ",".join([param for param in arguments])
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

        def _config(raw):
            # Code passes a config reference as var('x'); the form holds it as {{ var('x') }}
            raw = (raw or "").strip()
            return "{{ " + raw + " }}" if raw.startswith("var(") else None

        def _jinja_string_literal(source):
            # Parse without evaluating: native expressions such as var(...) must
            # not silently become literal SQL when converting code to a gem.
            try:
                parsed = Environment().parse("{{ " + source + " }}")
            except (TemplateSyntaxError, TypeError) as exc:
                raise ValueError("MultiColumnRename expects a constant Jinja string") from exc
            if (len(parsed.body) != 1 or not isinstance(parsed.body[0], nodes.Output)
                    or len(parsed.body[0].nodes) != 1
                    or not isinstance(parsed.body[0].nodes[0], nodes.Const)
                    or not isinstance(parsed.body[0].nodes[0].value, str)):
                raise ValueError("MultiColumnRename expects a constant Jinja string")
            return parsed.body[0].nodes[0].value

        def _schema():
            # Saved state stores schema as JSON of {name, dataType}; code from apply()
            # passes only the column names, e.g. ['a', 'b']. onChange restores data types.
            schema = parametersMap.get("schema")
            if self._is_empty_schema(schema) or schema == "None":
                return ""
            columns = _parse_py_literal(schema, None)
            if isinstance(columns, list) and all(isinstance(c, str) for c in columns):
                return json.dumps([{"name": c} for c in columns])
            return schema

        rename_method = parametersMap.get("renameMethod", "").strip()
        custom_expression = parametersMap.get("customExpression", "")
        # The empty value represents a gem with no method selected yet.
        known_methods = {"", *self.RENAME_METHODS}
        if rename_method not in known_methods:
            # apply() emits a quoted enum; unloadProperties() stores the enum
            # raw in _oldMacroProperties. Use that discriminator, not the SQL
            # expression's quotes: raw SQL may itself be a quoted identifier.
            rename_method = _jinja_string_literal(rename_method)
            if rename_method not in known_methods:
                raise ValueError("Unsupported MultiColumnRename renameMethod")
            custom_expression = _jinja_string_literal(custom_expression)

        return MultiColumnRename.MultiColumnRenameProperties(
            relation_name=_parse_py_literal(parametersMap.get('relation_name'), []),
            schema=_schema(),
            columnNames=self._stored_columns(
                _config(parametersMap.get("columnNames")) or _parse_py_literal(parametersMap.get("columnNames"), [])),
            renameMethod=rename_method,
            editType=_config(parametersMap.get('editType')) or parametersMap.get('editType').lstrip("'").rstrip("'"),
            editWith=parametersMap.get('editWith').lstrip("'").rstrip("'"),
            customExpression=custom_expression,
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", properties.schema or ""),
                MacroParameter("columnNames", json.dumps(properties.columnNames)),
                MacroParameter("renameMethod", properties.renameMethod),
                MacroParameter("editType", properties.editType),
                MacroParameter("editWith", properties.editWith),
                MacroParameter("customExpression", properties.customExpression),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        # Handle changes in the component's state and return the new state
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
            columnNames=self._stored_columns(component.properties.columnNames),
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        new_cols = []
        selected_cols: SubstituteDisabled = self.props.columnNames
        if self.props.renameMethod == "editPrefixSuffix":
            edit_str = self.props.editWith
            edit_type = self.props.editType
            for col_name in in0.columns:
                if col_name in selected_cols:
                    if edit_type == "Prefix":
                        new_cols.append(col(col_name).alias(edit_str + col_name))
                    elif edit_type == "Suffix":
                        new_cols.append(col(col_name).alias(col_name + edit_str))
                    else:
                        new_cols.append(col(col_name))
                else:
                    new_cols.append(col(col_name))
        else:
            columns_df = spark.createDataFrame([(c,) for c in selected_cols], ["column_name"])

            columns_df = columns_df.withColumn("value", expr(self.props.customExpression))

            col_dict = {row["column_name"]: row["value"] for row in columns_df.collect()}

            for col_name in in0.columns:
                if col_name in col_dict.keys():
                    new_cols.append(col(col_name).alias(col_dict[col_name]))
                else:
                    new_cols.append(col(col_name))

        return in0.select(*new_cols)
