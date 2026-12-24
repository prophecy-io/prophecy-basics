import dataclasses
import json
import re
from jinja2 import Environment, nodes
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class GenerateRows(MacroSpec):
    name: str = "GenerateRows"
    projectName: str = "prophecy_basics"
    category: str = "Prepare"
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class GenerateRowsProperties(MacroProperties):
        relation_name: List[str] = field(default_factory=list)
        schema: str = ""
        init_expr: Optional[str] = None
        condition_expr: Optional[str] = None
        loop_expr: Optional[str] = None
        column_name: Optional[str] = None
        max_rows: Optional[str] = "100"
        force_mode: Optional[str] = "recursive"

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
        row_generation = StepContainer().addElement(
            Step().addElement(
                StackLayout(height="100%")
                .addElement(
                    TitleElement("*Configure row generation strategy")
                )
                .addElement(TextBox("Initialization expression").bindPlaceholder(
                    """Row generation would start from this. eg: 1 or payload.col_name""").bindProperty("init_expr"))
                .addElement(TextBox("Condition expression").bindPlaceholder(
                    """Breaking condition to stop loop. eg: value < 10 or value < payload.col_name""").bindProperty(
                    "condition_expr"))
                .addElement(TextBox("Loop expression (usually incremental)").bindPlaceholder(
                    """Step to increment with in every iteration. eg: value + 1 or value + payload.col_name""").bindProperty(
                    "loop_expr"))
            )
        )

        create_column = StepContainer().addElement(
            Step().addElement(
                StackLayout(height="100%")
                .addElement(
                    TitleElement("*Choose output column name")
                )
                .addElement(TextBox("").bindPlaceholder(
                    """value""").bindProperty("column_name"))
            )
        )

        advanced_options = StepContainer().addElement(
            Step().addElement(
                StackLayout(height="100%")
                .addElement(
                    TitleElement("Advanced options")
                )
                .addElement(TextBox("Max rows per iteration (default: 100)").bindPlaceholder(
                    """100""").bindProperty("max_rows"))
            )
        )

        return Dialog("GenerateRows").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(
                Ports(allowInputAddOrDelete=True, allowCustomOutputSchema=True),
                "content"
            )
            .addColumn(
                StackLayout(height="100%")
                .addElement(create_column)
                .addElement(row_generation)
                .addElement(advanced_options)
            )
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super().validate(context, component)
        props = component.properties

        if len(component.ports.inputs) > 1:
            diagnostics.append(
                Diagnostic(
                    "component.ports.inputs",
                    "Generate Rows takes at most one input. Remove the extra inputs.",
                    SeverityLevelEnum.Error
                )
            )
        elif component.ports.inputs and any(not name or not name.strip() for name in props.relation_name or [""]):
            diagnostics.append(
                Diagnostic(
                    "component.properties.relation_name",
                    "The input's name could not be found. Reconnect the input or give the upstream step a name.",
                    SeverityLevelEnum.Error
                )
            )

        # Validate init_expr
        if props.init_expr is None or props.init_expr.strip() == "":
            diagnostics.append(
                Diagnostic(
                    "component.properties.init_expr",
                    "Initialization expression is required and cannot be empty",
                    SeverityLevelEnum.Error
                )
            )

        # Validate condition_expr
        if props.condition_expr is None or props.condition_expr.strip() == "":
            diagnostics.append(
                Diagnostic(
                    "component.properties.condition_expr",
                    "Condition expression is required and cannot be empty",
                    SeverityLevelEnum.Error
                )
            )

        # Validate loop_expr
        if props.loop_expr is None or props.loop_expr.strip() == "":
            diagnostics.append(
                Diagnostic(
                    "component.properties.loop_expr",
                    "Loop expression is required and cannot be empty",
                    SeverityLevelEnum.Error
                )
            )

        # Validate column_name
        if props.column_name is None or props.column_name.strip() == "":
            diagnostics.append(
                Diagnostic(
                    "component.properties.column_name",
                    "Column name is required and cannot be empty",
                    SeverityLevelEnum.Error
                )
            )

        # Validate max_rows - warning only, default to 100 if not provided
        if props.max_rows is not None:
            try:
                max_rows_int = int(props.max_rows)
                if max_rows_int <= 0:
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.max_rows",
                            "Max rows must be a positive integer, will default to 100",
                            SeverityLevelEnum.Warning
                        )
                    )
            except ValueError:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.max_rows",
                        "Max rows must be a valid integer, will default to 100",
                        SeverityLevelEnum.Warning
                    )
                )

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # No input port: generator-only mode, the macro builds the sequence from scratch
        if not newState.ports.inputs:
            return self._with_port_hints(
                newState.bindProperties(dataclasses.replace(newState.properties, schema="", relation_name=[]))
            )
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
            relation_name=relation_name
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = f"Generated rows in {props.column_name}" if props.column_name else "Generated rows"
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

    def apply(self, props: GenerateRowsProperties) -> str:

        # generate the actual macro call given the component's
        resolved_macro_name = f"{self.projectName}.{self.name}"

        def safe_str(val):
            """Safely convert a value to a SQL string literal, handling None and empty strings"""
            if val is None or val == "":
                return "''"
            if isinstance(val, str):
                # Escape single quotes for SQL string literals ('' represents a single quote in SQL)
                escaped = val.replace("'", "''")
                return f"'{escaped}'"
            return f"'{str(val)}'"

        # Default max_rows to 100 if not provided or invalid
        max_rows_value = props.max_rows
        if max_rows_value is None or max_rows_value.strip() == "":
            max_rows_value = "100"
        else:
            try:
                max_rows_int = int(max_rows_value)
                if max_rows_int <= 0:
                    max_rows_value = "100"
            except ValueError:
                max_rows_value = "100"

        arguments = [
            str(props.relation_name),
            safe_str(props.schema),
            # the expressions are SQL, with their own quotes and backslashes: written as Jinja string literals
            # (json.dumps) the macro receives them exactly
            json.dumps(str(props.init_expr), ensure_ascii=False),
            json.dumps(str(props.condition_expr), ensure_ascii=False),
            json.dumps(str(props.loop_expr), ensure_ascii=False),
            "'" + str(props.column_name) + "'",
            "'" + str(max_rows_value) + "'",
            "'" + str(props.force_mode) + "'"
        ]

        params = ",".join(arguments)
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # --- GenerateRows.loadProperties -----------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        p = self.convertToParameterMap(properties.parameters)

        def _jinja_string(source):
            # the value of a Jinja string token such as "a \\"b\\"", read without evaluating anything
            node = Environment().parse("{{ " + source + " }}").body[0].nodes[0]
            if not (isinstance(node, nodes.Const) and isinstance(node.value, str)):
                raise ValueError(source)
            return node.value

        # code from apply() quotes force_mode; saved state (unloadProperties) holds every value raw
        force_mode = (p.get('force_mode') or "").strip()
        from_code = len(force_mode) >= 2 and force_mode[0] == force_mode[-1] == "'"

        def _expr(name):
            raw = p.get(name) or ""
            if from_code and raw.strip().startswith('"'):
                try:
                    return _jinja_string(raw.strip())
                except Exception:
                    pass
            # code written before the expressions were escaped ('...'), and saved state, load as before
            return raw.lstrip("'").rstrip("'") if from_code else raw

        # --- turn the stored text "['seed1']" back into a real list -------------
        raw_rel = p.get('relation_name', '')
        try:
            relation_name_list = (
                json.loads(raw_rel.replace("'", '"'))
                if raw_rel.strip() not in ['', '[]']
                else []
            )
        except json.JSONDecodeError:
            # if it's something like 'seed1' just wrap it in a list
            relation_name_list = [raw_rel.strip()] if raw_rel.strip() else []

        return GenerateRows.GenerateRowsProperties(
            relation_name=relation_name_list,  # <-- now always a list
            schema=p.get("schema", "").lstrip("'").rstrip("'") if p.get("schema", "") else "",
            init_expr=_expr('init_expr'),
            condition_expr=_expr('condition_expr'),
            loop_expr=_expr('loop_expr'),
            column_name=p.get('column_name').lstrip("'").rstrip("'"),
            max_rows=p.get('max_rows').lstrip("'").rstrip("'"),
            force_mode=p.get('force_mode').lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # Convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("init_expr", properties.init_expr),
                MacroParameter("condition_expr", properties.condition_expr),
                MacroParameter("loop_expr", properties.loop_expr),
                MacroParameter("column_name", properties.column_name),
                MacroParameter("max_rows", properties.max_rows),
                MacroParameter("force_mode", properties.force_mode)
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        if not component.ports.inputs:
            return self._with_port_hints(
                component.bindProperties(dataclasses.replace(component.properties, schema="", relation_name=[]))
            )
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
            relation_name=relation_name
        )
        return self._with_port_hints(component.bindProperties(newProperties))