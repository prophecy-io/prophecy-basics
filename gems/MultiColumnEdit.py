import ast
import dataclasses
import json

import re
from jinja2 import Environment, TemplateSyntaxError, nodes
from prophecy.cb.server.base.ComponentBuilderBase import SubstituteDisabled
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import *


class MultiColumnEdit(MacroSpec):
    name: str = "MultiColumnEdit"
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

    @dataclass(frozen=True)
    class MultiColumnEditProperties(MacroProperties):
        # properties for the component with default values
        columnNames: List[str] = field(default_factory=list)
        schema: str = ""
        prefixSuffixOption: str = "Prefix"
        prefixSuffixToBeAdded: str = ""
        changeOutputFieldName: bool = False
        expressionToBeApplied: str = ""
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
    def _adds_prefix(props) -> bool:
        return props.prefixSuffixOption.lower() == "prefix"

    @classmethod
    def _new_column_name(cls, props, col: str) -> str:
        if cls._adds_prefix(props):
            return props.prefixSuffixToBeAdded + col
        return col + props.prefixSuffixToBeAdded

    def dialog(self) -> Dialog:
        dialog = Dialog("MultiColumnEdit").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height="100%")
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(
                                SchemaColumnsDropdown(
                                    "Selected columns to edit", appearance="minimal"
                                )
                                .withMultipleSelection()
                                .bindSchema("component.ports.inputs[0].schema")
                                .bindProperty("columnNames")
                            )
                            .addElement(
                                StackLayout(height="100%")
                                .addElement(
                                    Checkbox(
                                        "Maintain the original columns and add prefix/suffix to the new column"
                                    ).bindProperty("changeOutputFieldName")
                                )
                                .addElement(
                                    Condition()
                                    .ifEqual(
                                        PropExpr("component.properties.changeOutputFieldName"),
                                        BooleanExpr(True),
                                    )
                                    .then(
                                        ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            SelectBox("")
                                            .addOption("Prefix", "Prefix")
                                            .addOption("Suffix", "Suffix")
                                            .bindProperty("prefixSuffixOption"),
                                            "15%",
                                        )
                                        .addColumn(
                                            TextBox("")
                                            .bindPlaceholder("Example: new_")
                                            .bindProperty("prefixSuffixToBeAdded"),
                                            "85%",
                                        )
                                    )
                                )
                            )
                        )
                    )
                )
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(
                                TitleElement(
                                    "Build a single expression to apply to all selected columns"
                                )
                            )
                            .addElement(
                                ExpressionBox(language="sql")
                                .bindProperty("expressionToBeApplied")
                                .bindPlaceholder(
                                    "Write sql expression considering `column_value` as column value and `column_name` as column name string literal. Example:\nFor column value: column_value * 100\nFor column name: upper(column_name)"
                                )
                                .withGroupBuilder(GroupBuilderType.EXPRESSION)
                                .withUnsupportedExpressionBuilderTypes(
                                    [ExpressionBuilderType.INCREMENTAL_EXPRESSION]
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
                                "**In Select Expression, use column_name to refer to the column’s name and column_value to apply logic on its value** \n\n"
                                "* **column_name** : Use **column_name** as a placeholder in your expression—it will automatically apply the logic to each selected column in the table. \n\n"
                                "* **column_value** : Use **column_value** as a placeholder in your expression—it dynamically represents the value of each selected column when applying the logic. \n\n"
                                "Let's understand from a simple example \n\n"
                                "**Input:**\n\n"
                                "| id | country | first_name | age |\n"
                                "|----|---------|------------|------|\n"
                                "| 1  | usa     | John       | 50   |\n\n"
                                "➤ **Example of column_name**\n"
                                "✔ Selected columns to edit are **country, first_name**\n"
                                "✔ Expression: **upper(column_name)** \n\n"
                                "**Output:**\n\n"
                                "| id | country | first_name | age |\n"
                                "|----|---------|------------|------|\n"
                                "| 1  | USA     | JOHN       | 50   |\n\n"
                                "➤ **Example of column_value**\n"
                                "✔ Selected column to edit is **age**\n"
                                "✔ Expression: **column_value*1.5** \n\n"
                                "**Output:**\n\n"
                                "| id | country | first_name | age |\n"
                                "|----|---------|------------|------|\n"
                                "| 1  | USA     | JOHN       | 75   |\n\n"
                            )
                        ],
                    )
                )
            )
        )
        return dialog

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(MultiColumnEdit, self).validate(context, component)
        props = component.properties

        if len(component.properties.columnNames) == 0:
            diagnostics.append(
                Diagnostic(
                    "component.properties.columnNames",
                    "Please select a column for the operation",
                    SeverityLevelEnum.Error,
                )
            )

        if len(component.properties.expressionToBeApplied) == 0:
            diagnostics.append(
                Diagnostic(
                    "component.properties.expressionToBeApplied",
                    "Please give an expression to apply",
                    SeverityLevelEnum.Error,
                )
            )

        if component.properties.changeOutputFieldName:
            if len(component.properties.prefixSuffixOption) > 0:
                if len(component.properties.prefixSuffixToBeAdded) == 0:
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.prefixSuffixToBeAdded",
                            "Please add prefix or suffix",
                            SeverityLevelEnum.Error,
                        )
                    )

        if len(component.properties.columnNames) > 0 and self._is_empty_schema(component.properties.schema):
            diagnostics.append(
                Diagnostic(
                    "component.properties.columnNames",
                    "Input schema is empty.",
                    SeverityLevelEnum.Warning,
                )
            )
        elif len(component.properties.columnNames) > 0:
            schema_names = [col["name"] for col in json.loads(component.properties.schema)]
            schema_by_lower = {name.lower(): name for name in schema_names}

            missingKeyColumns = [
                col
                for col in component.properties.columnNames
                if col.lower() not in schema_by_lower
            ]

            if missingKeyColumns:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.columnNames",
                        f"Selected columns {missingKeyColumns} are not present in input schema.",
                        SeverityLevelEnum.Error,
                    )
                )

            edits_in_place = not component.properties.changeOutputFieldName
            if edits_in_place:
                for col in component.properties.columnNames:
                    actual = schema_by_lower.get(col.lower())
                    if actual is not None and col not in schema_names:
                        diagnostics.append(
                            Diagnostic(
                                "component.properties.columnNames",
                                f"Column '{col}' is called '{actual}' in the input. Select it again.",
                                SeverityLevelEnum.Error,
                            )
                        )

            if component.properties.changeOutputFieldName and len(component.properties.prefixSuffixToBeAdded) > 0:
                taken = {name.strip().lower() for name in schema_names}
                clashes = []
                for col in component.properties.columnNames:
                    new_name = self._new_column_name(component.properties, col)
                    key = new_name.strip().lower()
                    if key in taken:
                        clashes.append(f"'{new_name}' (from '{col}')")
                    taken.add(key)
                if clashes:
                    kind = "prefix" if self._adds_prefix(component.properties) else "suffix"
                    shown = ", ".join(clashes[:5]) + (f" and {len(clashes) - 5} more" if len(clashes) > 5 else "")
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.prefixSuffixToBeAdded",
                            f"Adding {kind} '{component.properties.prefixSuffixToBeAdded}' gives {shown}, "
                            f"a name another output column also has. Choose a different {kind}.",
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
            description = f"Edited columns: {self._names(props.columnNames)}" if props.columnNames else "Edits selected columns"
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

    def apply(self, props: MultiColumnEditProperties) -> str:

        # Get existing column names
        if self._is_empty_schema(props.schema):
            raise ValueError(f"{self.name}: input schema is empty")
        allColumnNames = [field["name"] for field in json.loads(props.schema)]

        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        arguments = [
            str(props.relation_name),
            (
                props.expressionToBeApplied.replace("{{", "").replace("}}", "").strip()
                if "{{" in props.expressionToBeApplied
                # a Jinja string literal Jinja reads back as exactly the SQL: backslashes (regex escapes such as
                # '\\s') and double quotes (Snowflake identifiers) are escaped, not decoded or ending the string
                else json.dumps(str(props.expressionToBeApplied), ensure_ascii=False)
            ),
            str(allColumnNames),
            str(props.columnNames),
            str(props.changeOutputFieldName).lower(),
            "'" + props.prefixSuffixOption + "'",
            "'" + props.prefixSuffixToBeAdded + "'",
        ]
        params = ",".join([param for param in arguments])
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

        # Load the component's state given default macro property representation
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

        def _schema():
            # Saved state carries schema; code from apply() only carries the macro's
            # allColumnNames. Data types are not in the code: onChange restores them.
            schema = parametersMap.get("schema")
            if not self._is_empty_schema(schema) and schema != "None":
                return schema
            columns = _parse_py_literal(parametersMap.get("allColumnNames"), [])
            return json.dumps([{"name": c} for c in columns]) if columns else ""

        def _expression():
            # Code from apply() holds the SQL as a Jinja string literal: read it the way Jinja does, so code written
            # before it was escaped keeps the meaning it ran with. Saved state holds the SQL raw, and a config
            # reference is a Jinja expression, not a string: both are kept as they are.
            raw = parametersMap.get("expressionToBeApplied") or ""
            if _is_quoted(parametersMap.get("prefixSuffixOption")):
                try:
                    return _jinja_string_literal(raw)
                except ValueError:
                    pass
                return raw.lstrip('"').rstrip('"')
            return raw

        return MultiColumnEdit.MultiColumnEditProperties(
            relation_name=_parse_py_literal(parametersMap.get('relation_name'), []),
            schema=_schema(),
            columnNames=_parse_py_literal(parametersMap.get("columnNames"), []),
            expressionToBeApplied=_expression(),
            changeOutputFieldName=parametersMap.get("changeOutputFieldName").lower()
            == "true",
            prefixSuffixOption=parametersMap.get('prefixSuffixOption').lstrip("'").rstrip("'"),
            prefixSuffixToBeAdded=parametersMap.get('prefixSuffixToBeAdded').lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # Convert the component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", properties.schema or ""),
                MacroParameter("columnNames", json.dumps(properties.columnNames)),
                MacroParameter(
                    "expressionToBeApplied", str(properties.expressionToBeApplied)
                ),
                MacroParameter(
                    "changeOutputFieldName",
                    str(properties.changeOutputFieldName).lower(),
                ),
                MacroParameter("prefixSuffixOption", str(properties.prefixSuffixOption)),
                MacroParameter(
                    "prefixSuffixToBeAdded", str(properties.prefixSuffixToBeAdded)
                ),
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
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        new_cols = []
        add_cols = []
        selected_cols = self.props.columnNames
        change_field_name_flag = self.props.changeOutputFieldName
        expression_template = self.props.expressionToBeApplied
        prefix_suffix = self.props.prefixSuffixOption
        prefix_suffix_value = self.props.prefixSuffixToBeAdded

        for col_name in in0.columns:
            if col_name in selected_cols:
                expression = expression_template.replace("column_value", "`" + col_name + "`").replace("column_name",
                                                                                                       "'" + col_name + "'")
                if change_field_name_flag:
                    if prefix_suffix == "Prefix":
                        add_cols.append(expr(expression).alias(prefix_suffix_value + col_name))
                    else:
                        add_cols.append(expr(expression).alias(col_name + prefix_suffix_value))
                    new_cols.append(col_name)
                    pass
                else:
                    new_cols.append(expr(expression).alias(col_name))
            else:
                new_cols.append(col_name)

        return in0.select(*(new_cols + add_cols))
