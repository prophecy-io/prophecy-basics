import ast
import dataclasses
import json
import re
from dataclasses import dataclass

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *

@dataclass(frozen=True)
class ColumnExpr:
    expression: str
    format: Optional[str]


@dataclass(frozen=True)
class OrderByRule:
    expression: ColumnExpr
    sortType: str = "asc"
    _row_id: Optional[str] = None

class Tile(MacroSpec):
    name: str = "Tile"
    projectName: str = "prophecy_basics"
    category: str = "Prepare"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        # ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    NUMERIC_TYPES = ("Bigint", "Long", "Integer", "Short", "Byte", "Float", "Double", "Decimal")
    GENERATED_COLUMNS = {
        "equal_sum_tile": ("total_sum", "sort_pos", "running_sum", "prelim_tile", "Tile_Num", "tile_sum", "Tile_SequenceNum"),
        "equal_records_tile": ("provisional_tile", "group_tile", "Tile_Num", "Tile_RecordCount", "Tile_SequenceNum"),
        "smart_tile": ("mean_val", "stddev_val", "Tile_Num", "TileSequence_Num"),
        "unique_value_tile": ("Tile_Num", "Tile_SequenceNum"),
        "manual_tile": ("Tile_Num", "Tile_SequenceNum"),
    }
    SMART_TILE_LABEL_COLUMNS = ("SmartTile_BaseLabel", "SmartTile_LowerBound", "SmartTile_UpperBound", "SmartTile_Num")

    @dataclass(frozen=True)
    class TileProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        schema: str = ""
        tile_method: str = "equal_sum_tile"
        number_of_tiles: str = ""
        sum_column_name: str = ""
        orderByColumns: List[OrderByRule] = field(default_factory=list)
        groupby_column_names: List[str] = field(default_factory=list)
        smart_tile_column_name: str = ""
        column_output_method_smartTile: str = "no_output_column_smartTile"
        unique_value_column_name: List[str] = field(default_factory=list)
        manual_tile_column_name: str = ""
        manual_tiles_cutoff: str = ""
        donot_split_tile_column_names: List[str] = field(default_factory=list)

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
        select_tiling_radio_box = (RadioGroup("")
                                   .addOption("Equal Sum", "equal_sum_tile",
                                              description=("This option assigns tiles to cover a range of values where each tile has the same total of the sum field based on the sort order of the incoming records"))
                                   .addOption("Equal Records", "equal_records_tile",
                                              description="Input records are divided into the specified amount of tiles so that each tile is assigned the same amount of records"
                                              )
                                   .addOption("Smart Tile", "smart_tile",
                                              description="This option creates tiles based on the standard deviation of the values in the specified field. The tiles assigned indicate whether the record's value falls within the average range (=0), above the average (1), or below the average (-1)"
                                              )
                                   .addOption("Unique Value", "unique_value_tile",
                                              description="This option assign a unique tile for every unique value in a specified field or fields. If multiple fields are specified, a tile is assigned based on that combination of values"
                                              )
                                   .addOption("Manual", "manual_tile",
                                              description="The user can specify the cutoffs for the tiles by typing a value on a new line for each range"
                                              )
                                   .setOptionType("button")
                                   .setVariant("medium")
                                   .setButtonStyle("solid")
                                   .bindProperty("tile_method")
                                   )

        order_by_table = BasicTable(
            "OrderByTable",
            height="200px",
            columns=[
                Column(  # 1st column – expression editor
                    "Order By Columns",
                    "expression.expression",
                    ExpressionBox(ignoreTitle=True, language="sql")
                    .bindPlaceholders()
                    .withSchemaSuggestions()
                    .bindLanguage("${record.expression.format}"),
                    ),
                Column(  # 2nd column – ASC / DESC etc.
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

        equal_sum_params_ui = (
            StackLayout(gap="1rem", height="100%",direction="vertical", width="100%")
            .addElement(TextBox("Number of Tiles").bindProperty("number_of_tiles").bindPlaceholder(""))
            .addElement(StackLayout(height="100%")
            .addElement(
                SchemaColumnsDropdown("Select Sum Column", appearance="default")
                .bindSchema("component.ports.inputs[0].schema")
                .bindProperty("sum_column_name")
            )
            )

            .addElement(SchemaColumnsDropdown("Select group by columns (Optional)", appearance="default")
                        .withMultipleSelection()
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("groupby_column_names"))
        )

        equal_records_params_ui = (
            StackLayout(gap="1rem", height="100%",direction="vertical", width="100%")
            .addElement(TextBox("Number of Tiles").bindProperty("number_of_tiles").bindPlaceholder(""))
            .addElement(SchemaColumnsDropdown("Select group by columns (Optional)", appearance="default")
                        .withMultipleSelection()
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("groupby_column_names"))
            .addElement(SchemaColumnsDropdown("Do not split tile on Columns (Optional)", appearance="default")
                        .withMultipleSelection()
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("donot_split_tile_column_names"))
        )

        smart_tile_params_ui = (
            StackLayout(gap="1rem", height="100%",direction="vertical", width="100%")
            .addElement(SchemaColumnsDropdown("Select Tile Numeric Column", appearance="default")
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("smart_tile_column_name")
                        )
            .addElement(SchemaColumnsDropdown("Select group by columns (Optional)", appearance="default")
                        .withMultipleSelection()
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("groupby_column_names"))
            .addElement(RadioGroup("")
                        .addOption("Do not output name column", "no_output_column_smartTile",
                                   description=("This option assigns tiles to cover a range of values where each tile has the same total of the Sum field based on the sort order of the incoming records"))
                        .addOption("Output name column", "output_column_smartTile",
                                   description=("An additional descriptive output field name is appended to the output. Descriptors include Average, Above Average, High, Extremely High, Below Average, Low, and Extremely Low"))
                        .addOption("Output verbose name column", "output_verbose_column_smartTile",
                                   description=("In addition to the descriptors mentioned above, the value range that the tile indicates is listed in parenthesis. For example, High (12750 to 155000)"))
                        .setOptionType("button")
                        .setVariant("medium")
                        .setButtonStyle("solid")
                        .bindProperty("column_output_method_smartTile")
                        )
        )

        unique_value_tile_params_ui = (
            StackLayout(gap="1rem", height="100%",direction="vertical", width="100%")
            .addElement(SchemaColumnsDropdown("Select Unique Column", appearance="default")
                        .withMultipleSelection()
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("unique_value_column_name"))
            .addElement(SchemaColumnsDropdown("Select group by columns (Optional)", appearance="default")
                        .withMultipleSelection()
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("groupby_column_names"))
        )

        manual_tile_params_ui = (
            StackLayout(gap="1rem", height="100%",direction="vertical", width="100%")
            .addElement(SchemaColumnsDropdown("Select Tile Numeric Column", appearance="default")
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("manual_tile_column_name")
                        )
            .addElement(TextBox("Enter one or more tile cutoffs").bindProperty("manual_tiles_cutoff").bindPlaceholder("Enter each tile's upper limit separated by comma in the box provided"))
        )

        return Dialog("tiling_dialog_box").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height="100%")
                .addElement(
                    StepContainer()
                    .addElement(
                        Step()
                        .addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Select tiling method"))
                            .addElement(
                                select_tiling_radio_box
                            )
                        )
                    )
                )
                .addElement(
                    StepContainer()
                    .addElement(
                        Step()
                        .addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Select tiling options"))
                            .addElement(
                                Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("equal_sum_tile")).then(equal_sum_params_ui)
                            )
                            .addElement(
                                Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("equal_records_tile")).then(equal_records_params_ui)
                            )
                            .addElement(
                                Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("smart_tile")).then(smart_tile_params_ui)
                            )
                            .addElement(
                                Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("unique_value_tile")).then(unique_value_tile_params_ui)
                            )
                            .addElement(
                                Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("manual_tile")).then(manual_tile_params_ui)
                            )
                        )
                    )
                )
                .addElement(
                    Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("equal_sum_tile")).then(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%")
                                .addElement(TitleElement("Order rows within each group (Optional)"))
                                .addElement(order_by_table.bindProperty("orderByColumns"))
                            )
                        )
                    )
                )
                .addElement(
                    Condition().ifEqual(PropExpr("component.properties.tile_method"), StringExpr("equal_records_tile")).then(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%")
                                .addElement(TitleElement("Order rows within each group (Optional)"))
                                .addElement(order_by_table.bindProperty("orderByColumns"))
                            )
                        )
                    )
                )

            )
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(Tile, self).validate(context, component)
        if self._is_empty_schema(component.properties.schema):
            # Every tile method checks columns against the schema; report it once instead
            diagnostics.append(
                Diagnostic("component.properties.tile_method", "Input schema is empty.", SeverityLevelEnum.Warning)
            )
            return diagnostics
        schema_js = json.loads(component.properties.schema)
        input_types = {col["name"].lower(): col["dataType"] for col in schema_js}
        props = component.properties
        method = props.tile_method

        if method not in self.GENERATED_COLUMNS:
            diagnostics.append(
                Diagnostic("component.properties.tile_method", "Choose a tiling method.", SeverityLevelEnum.Error)
            )
        else:
            generated = list(self.GENERATED_COLUMNS[method])
            if method == "smart_tile" and props.column_output_method_smartTile != "no_output_column_smartTile":
                generated += self.SMART_TILE_LABEL_COLUMNS
            input_names = {col["name"].lower(): col["name"] for col in schema_js}
            for name in generated:
                if name.lower() in input_names:
                    diagnostics.append(
                        Diagnostic(
                            "component.properties.tile_method",
                            f"The input already has a column named {input_names[name.lower()]}, which this tiling method adds. Rename it before this gem.",
                            SeverityLevelEnum.Error,
                        )
                    )

        if component.properties.tile_method in ("equal_sum_tile", "equal_records_tile"):
            num_tiles = component.properties.number_of_tiles
            if not num_tiles.isdigit():
                diagnostics.append(
                    Diagnostic("component.properties.number_of_tiles", f"Number of tiles should be an integer value greater than 0", SeverityLevelEnum.Error)
                )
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
        if method == "equal_sum_tile":
            self._check_numeric_column(diagnostics, "sum_column_name", props.sum_column_name,
                                       "Select the column to sum.", "sum column", input_types)
        if method == "smart_tile":
            self._check_numeric_column(diagnostics, "smart_tile_column_name", props.smart_tile_column_name,
                                       "Select the column for smart tiling.", "smart tile column", input_types)
        if method == "manual_tile":
            self._check_numeric_column(diagnostics, "manual_tile_column_name", props.manual_tile_column_name,
                                       "Select the column to tile.", "manual tile column", input_types)
            if component.properties.manual_tiles_cutoff == "":
                diagnostics.append(
                    Diagnostic("component.properties.manual_tiles_cutoff", f"Enter each tile's cutoff as upper limit comma separated in increasing order", SeverityLevelEnum.Error)
                )
            else:
                manual_tile_cutoff_list = (component.properties.manual_tiles_cutoff).split(',')
                trimmed = [s.strip() for s in manual_tile_cutoff_list]
                if not all(s.isdigit() for s in trimmed):
                    diagnostics.append(
                        Diagnostic("component.properties.manual_tiles_cutoff", f"Enter each tile's cutoff as upper limit comma separated in increasing order", SeverityLevelEnum.Error)
                    )
                else:
                    nums = list(map(int, trimmed))
                    is_sequential = all(nums[i] < nums[i+1] for i in range(len(nums) - 1))
                    if not is_sequential:
                        diagnostics.append(
                            Diagnostic("component.properties.manual_tiles_cutoff", f"Enter each tile's cutoff as upper limit comma separated in increasing order", SeverityLevelEnum.Error)
                        )
        if method == "unique_value_tile":
            if len(props.unique_value_column_name) == 0:
                diagnostics.append(
                    Diagnostic("component.properties.unique_value_column_name", "Select at least one column for Unique Tile.", SeverityLevelEnum.Error)
                )
            else:
                self._check_columns_exist(diagnostics, "unique_value_column_name", props.unique_value_column_name, input_types)
        if method in ("equal_sum_tile", "equal_records_tile", "smart_tile", "unique_value_tile"):
            self._check_columns_exist(diagnostics, "groupby_column_names", props.groupby_column_names, input_types)
        if method == "equal_records_tile":
            self._check_columns_exist(diagnostics, "donot_split_tile_column_names", props.donot_split_tile_column_names, input_types)
        return diagnostics

    def _check_numeric_column(self, diagnostics, prop, column, empty_message, label, input_types):
        path = f"component.properties.{prop}"
        if not column:
            diagnostics.append(Diagnostic(path, empty_message, SeverityLevelEnum.Error))
        elif column.lower() not in input_types:
            diagnostics.append(
                Diagnostic(path, f"Column '{column}' is not in the input. Choose another column.", SeverityLevelEnum.Error)
            )
        else:
            data_type = input_types[column.lower()]
            if data_type.split("(")[0].strip() not in self.NUMERIC_TYPES:
                diagnostics.append(
                    Diagnostic(path, f"The {label} must be numeric; '{column}' is {data_type}.", SeverityLevelEnum.Error)
                )

    def _check_columns_exist(self, diagnostics, prop, columns, input_types):
        missing = [col for col in columns if col.lower() not in input_types]
        if missing:
            diagnostics.append(
                Diagnostic(
                    f"component.properties.{prop}",
                    f"These columns are not in the input: {', '.join(missing)}. Remove them or reconnect the input.",
                    SeverityLevelEnum.Error,
                )
            )

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        if self._is_empty_schema(newState.ports.inputs[0].schema):
            raise ValueError(f"{self.name}: input schema is empty")
        schema = (json.loads(newState.ports.inputs[0].schema) if isinstance(newState.ports.inputs[0].schema, str) else (newState.ports.inputs[0].schema or {}))
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in schema["fields"]]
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
            description = f"Adds {props.tile_method.replace('_tile', '').replace('_', ' ')} tile number"
            if props.groupby_column_names:
                description += f" per {self._names(props.groupby_column_names)}"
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

    def apply(self, props: TileProperties) -> str:
        # Generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        order_rules: List[dict] = [
            {
                "expression": {
                    "expression": expr,
                    "format": r.expression.format or "sql",
                },
                "sortType": r.sortType,
            }
            for r in props.orderByColumns
            for expr in [(r.expression.expression or "").strip()]  # temp var
            if expr  # keep non-empty
        ]

        def safe_str(val):
            if val is None or val == "":
                return "''"
            if isinstance(val, list):
                return str(val)
            # Escape backslashes and single quotes so values containing
            # apostrophes (e.g. column names like "Feb' 24" or the schema)
            # remain a valid Jinja string literal in the generated macro call.
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'"

        arguments = [
            str(props.relation_name),
            safe_str(props.schema),
            safe_str(props.tile_method),
            safe_str(props.number_of_tiles),
            safe_str(props.sum_column_name),
            str(order_rules),
            safe_str(props.groupby_column_names),
            safe_str(props.smart_tile_column_name),
            safe_str(props.column_output_method_smartTile),
            safe_str(props.unique_value_column_name),
            safe_str(props.manual_tile_column_name),
            safe_str(props.manual_tiles_cutoff),
            safe_str(props.donot_split_tile_column_names),
        ]

        params = ",".join(arguments)
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        parametersMap = self.convertToParameterMap(properties.parameters)

        def _parse_py_literal(raw, default):
            # apply() emits list params as str(<python value>) (single-quoted
            # repr), so the inverse is ast.literal_eval — NOT json.loadsq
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

        raw_rel = parametersMap.get("relation_name") or "[]"
        raw_schema = parametersMap.get("schema") or ""
        raw_order = parametersMap.get("orderByColumns") or "[]"
        raw_group = parametersMap.get("groupby_column_names") or "[]"
        raw_unique = parametersMap.get("unique_value_column_name") or "[]"
        raw_donot_split = parametersMap.get("donot_split_tile_column_names") or "[]"

        return Tile.TileProperties(
            relation_name=_parse_py_literal(raw_rel, []),
            schema=raw_schema.lstrip("'").rstrip("'"),
            orderByColumns=_parse_order_columns(raw_order),
            groupby_column_names=_parse_py_literal(raw_group, []),
            unique_value_column_name=_parse_py_literal(raw_unique, []),
            tile_method=(parametersMap.get("tile_method") or "''").lstrip("'").rstrip("'"),
            number_of_tiles=(parametersMap.get("number_of_tiles") or "''").lstrip("'").rstrip("'"),
            sum_column_name=(parametersMap.get("sum_column_name") or "''").lstrip("'").rstrip("'"),
            smart_tile_column_name=(parametersMap.get("smart_tile_column_name") or "''").lstrip("'").rstrip("'"),
            column_output_method_smartTile=parametersMap.get(
                "column_output_method_smartTile", "''"
            ).lstrip("'").rstrip("'"),
            manual_tile_column_name=parametersMap.get(
                "manual_tile_column_name", "''"
            ).lstrip("'").rstrip("'"),
            manual_tiles_cutoff=(parametersMap.get("manual_tiles_cutoff") or "''").lstrip("'").rstrip("'"),
            donot_split_tile_column_names=_parse_py_literal(raw_donot_split, []),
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
                for r in (properties.orderByColumns or [])
            ]
        )
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("orderByColumns", order_by_json),
                MacroParameter("groupby_column_names", json.dumps(properties.groupby_column_names)),
                MacroParameter("unique_value_column_name", json.dumps(properties.unique_value_column_name)),
                MacroParameter("tile_method", str(properties.tile_method)),
                MacroParameter("number_of_tiles", str(properties.number_of_tiles)),
                MacroParameter("sum_column_name", str(properties.sum_column_name)),
                MacroParameter("smart_tile_column_name", str(properties.smart_tile_column_name)),
                MacroParameter("column_output_method_smartTile", str(properties.column_output_method_smartTile)),
                MacroParameter("manual_tile_column_name", str(properties.manual_tile_column_name)),
                MacroParameter("manual_tiles_cutoff", str(properties.manual_tiles_cutoff)),
                MacroParameter(
                    "donot_split_tile_column_names",
                    json.dumps(properties.donot_split_tile_column_names),
                ),
            ],
        )
    def updateInputPortSlug(self, component: Component, context: SqlContext):
        if self._is_empty_schema(component.ports.inputs[0].schema):
            raise ValueError(f"{self.name}: input schema is empty")
        schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in schema["fields"]]
        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            schema=json.dumps(fields_array),
            relation_name=relation_name
        )
        return self._with_port_hints(component.bindProperties(newProperties))
