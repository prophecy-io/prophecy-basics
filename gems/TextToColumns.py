import dataclasses
import json
import re

from prophecy.cb.server.base.ComponentBuilderBase import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession
from pyspark.sql.functions import *


class TextToColumns(MacroSpec):
    name: str = "TextToColumns"
    projectName: str = "prophecy_basics"
    category: str = "Parse"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = False

    @dataclass(frozen=True)
    class TextToColumnsProperties(MacroProperties):
        # properties for the component with default values
        columnNames: str = ""
        relation_name: List[str] = field(default_factory=list)
        delimiter: str = ""
        split_strategy: Optional[str] = ""
        noOfColumns: int = 1
        leaveExtraCharLastCol: str = "Leave extra in last column"
        splitColumnPrefix: str = "root"
        splitColumnSuffix: str = "generated"
        splitRowsColumnName: str = "generated_column"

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
        return Dialog("Macro").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout()
                .addElement(
                    StackLayout(height="100%")
                    .addElement(TitleElement("Select Column to Split"))
                    .addElement(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%").addElement(
                                    SchemaColumnsDropdown("", appearance="minimal")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("columnNames")
                                    .showErrorsFor("columnNames")
                                )
                            )
                        )
                    )
                    .addElement(
                        StepContainer().addElement(
                            Step().addElement(
                                StackLayout(height="100%")
                                .addElement(TitleElement("Delimiter"))
                                .addElement(
                                    TextBox("")
                                    .bindPlaceholder("delimiter")
                                    .bindProperty("delimiter")
                                )
                                .addElement(
                                    AlertBox(
                                        variant="success",
                                        _children=[
                                            Markdown(
                                                "**Column Split Delimiter Examples:**"
                                                "\n"
                                                "- **Tab-separated values:**"
                                                "\n"
                                                "   **Delimiter:** \\t"
                                                "\n"
                                                "   Example: Value1<tab>Value2<tab>Value3"
                                                "\n"
                                                "- **Newline-separated values:**"
                                                "\n"
                                                "   **Delimiter:** \\n"
                                                "\n"
                                                "   Example: Value1\\nValue2\\nValue3"
                                                "\n"
                                                "- **Pipe-separated values:**"
                                                "\n"
                                                "   **Delimiter:** |"
                                                "\n"
                                                "   Example: Value1|Value2|nValue3"
                                            )
                                        ],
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
                                RadioGroup("Select Split Strategy")
                                .addOption("Split to columns", "splitColumns")
                                .addOption("Split to rows", "splitRows")
                                .bindProperty("split_strategy")
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr("component.properties.split_strategy"),
                                    StringExpr("splitColumns"),
                                )
                                .then(
                                    StackLayout(height="100%")
                                    .addElement(
                                        ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            NumberBox(
                                                "Number of columns",
                                                placeholder=1,
                                                requiredMin=1,
                                            ).bindProperty("noOfColumns")
                                        )
                                        .addColumn()
                                        .addColumn()
                                        .addColumn()
                                        .addColumn()
                                    )
                                    .addElement(
                                        ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            SelectBox(
                                                titleVar="Extra Characters",
                                                defaultValue="Leave extra in last column",
                                            )
                                            .addOption(
                                                "Leave extra in last column",
                                                "leaveExtraCharLastCol",
                                            )
                                            .bindProperty("leaveExtraCharLastCol")
                                        )
                                        .addColumn(
                                            TextBox("Column Prefix")
                                            .bindPlaceholder(
                                                "Enter Generated Column Prefix"
                                            )
                                            .bindProperty("splitColumnPrefix")
                                        )
                                        .addColumn(
                                            TextBox("Column Suffix")
                                            .bindPlaceholder(
                                                "Enter Generated Column Suffix"
                                            )
                                            .bindProperty("splitColumnSuffix")
                                        )
                                    )
                                )
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr("component.properties.split_strategy"),
                                    StringExpr("splitRows"),
                                )
                                .then(
                                    ColumnsLayout(gap="1rem", height="100%")
                                    .addColumn(
                                        TextBox("Generated Column Name")
                                        .bindPlaceholder("Enter Generated Column Name")
                                        .bindProperty("splitRowsColumnName")
                                    )
                                    .addColumn()
                                    .addColumn()
                                )
                            )
                        )
                    )
                )
            )
        )

    @staticmethod
    def _is_empty_schema(schema) -> bool:
        # A schema is None or "" until the upstream schema has been inferred
        return schema is None or (isinstance(schema, str) and not schema.strip())

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(TextToColumns, self).validate(context, component)
        if len(component.properties.columnNames) == 0:
            diagnostics.append(
                Diagnostic(
                    "properties.columnNames",
                    "column name can not be empty",
                    SeverityLevelEnum.Error,
                )
            )
        if len(component.properties.delimiter) == 0:
            diagnostics.append(
                Diagnostic(
                    "properties.delimiter",
                    "delimiter can not be empty",
                    SeverityLevelEnum.Error,
                )
            )
        if len(component.properties.split_strategy) == 0:
            diagnostics.append(
                Diagnostic(
                    "properties.split_strategy",
                    "split strategy can not be empty",
                    SeverityLevelEnum.Error,
                )
            )
        if component.properties.split_strategy == "splitColumns":
            if component.properties.noOfColumns is None or component.properties.noOfColumns < 1:
                diagnostics.append(
                    Diagnostic(
                        "properties.noOfColumns",
                        "No of columns should be more than or equals to 1",
                        SeverityLevelEnum.Error,
                    )
                )
            if len(component.properties.splitColumnPrefix) == 0:
                diagnostics.append(
                    Diagnostic(
                        "properties.splitColumnPrefix",
                        "Please provide a prefix for generated column",
                        SeverityLevelEnum.Error,
                    )
                )
            if len(component.properties.splitColumnSuffix) == 0:
                diagnostics.append(
                    Diagnostic(
                        "properties.splitColumnSuffix",
                        "Please provide a suffix for generated column",
                        SeverityLevelEnum.Error,
                    )
                )
        if component.properties.split_strategy == "splitRows":
            if len(component.properties.splitRowsColumnName) == 0:
                diagnostics.append(
                    Diagnostic(
                        "properties.splitRowsColumnName",
                        "Please provide a generated column name",
                        SeverityLevelEnum.Error,
                    )
                )

        input_schema = component.ports.inputs[0].schema
        if self._is_empty_schema(input_schema):
            if len(component.properties.columnNames) > 0:
                diagnostics.append(
                    Diagnostic(
                        "properties.columnNames",
                        "Input schema is empty.",
                        SeverityLevelEnum.Warning,
                    )
                )
        elif len(component.properties.columnNames) > 0:
            # Extract all column names from the schema
            schema_fields = (
                json.loads(input_schema) if isinstance(input_schema, str) else input_schema
            )
            field_names = [field["name"] for field in schema_fields["fields"]]
            schema_cols_lower = set(col.lower() for col in field_names)

            if component.properties.columnNames.lower() not in schema_cols_lower:
                diagnostics.append(
                    Diagnostic(
                        "properties.columnNames",
                        f"Selected columns {component.properties.columnNames} are not present in input schema.",
                        SeverityLevelEnum.Error,
                    )
                )
            diagnostics.extend(self._output_name_clashes(component.properties, field_names))

        return diagnostics

    @staticmethod
    def _output_name_clashes(props, field_names) -> List[Diagnostic]:
        existing = {name.lower() for name in field_names}
        if props.split_strategy == "splitColumns":
            if props.noOfColumns is None or props.noOfColumns < 1 or not props.splitColumnPrefix or not props.splitColumnSuffix:
                return []
            generated = [
                f"{props.splitColumnPrefix}_{i}_{props.splitColumnSuffix}"
                for i in range(1, props.noOfColumns + 1)
            ]
            clashes = [name for name in generated if name.lower() in existing]
            path = "properties.splitColumnPrefix"
        elif props.split_strategy == "splitRows":
            name = props.splitRowsColumnName
            clashes = [name] if name and name.lower() in existing and name.lower() != props.columnNames.lower() else []
            path = "properties.splitRowsColumnName"
        else:
            return []
        if not clashes:
            return []
        return [
            Diagnostic(
                path,
                f"Generated column {', '.join(clashes)} already exists in the input; the output will have duplicate or renamed columns.",
                SeverityLevelEnum.Warning,
            )
        ]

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
            target = "rows" if props.split_strategy == "splitRows" else f"{props.noOfColumns} column{'' if props.noOfColumns == 1 else 's'}"
            delimiter = f" on '{props.delimiter}'" if props.delimiter else ""
            description = f"{props.columnNames or 'Column'} split{delimiter} into {target}"
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.RowsC if props.split_strategy == "splitRows" else PortIconEnum.ColumnsC,
                    incomingAliases=list(props.relation_name or []),
                )
                for port in component.ports.outputs
            ]
            return component.bindPorts(dataclasses.replace(component.ports, outputs=outputs))
        except (AttributeError, NameError, TypeError):
            return component

    def _is_regex_delimiter(self, delimiter: str) -> bool:
        # Auto-detect whether the delimiter is meant as a regex pattern or a plain literal.
        # Regex intent is assumed when the delimiter contains a character class [...],
        # a group (...), or a backslash escape (\t, \n, \d, \s, \|, ...). Everything else
        # (e.g. |, ., ,, ;, plain text) is treated as a literal.
        return bool(
            re.search(r"\[.+?\]", delimiter)
            or re.search(r"\(.+?\)", delimiter)
            or "\\" in delimiter
        )

    def _unescape_delimiter(self, delimiter: str) -> str:
        # Undo apply()'s re.escape of a literal delimiter (\| -> |); keep regexes as written.
        plain = re.sub(r"\\([^A-Za-z0-9])", r"\1", delimiter)
        if not self._is_regex_delimiter(plain) and re.escape(plain).replace('\\ ', ' ') == delimiter:
            return plain
        return delimiter

    def apply(self, props: TextToColumnsProperties) -> str:
        # You can now access self.relation_name here
        resolved_macro_name = f"{self.projectName}.{self.name}"

        # Regex delimiters (e.g. [,], \d+) are passed through untouched; literal delimiters
        # (e.g. |, ., ;) are re.escaped so their regex-special characters match literally.
        if self._is_regex_delimiter(props.delimiter):
            escaped_delimiter = props.delimiter
        else:
            escaped_delimiter = re.escape(props.delimiter).replace('\\ ', ' ')

        arguments = [
            str(props.relation_name),
            "'" + props.columnNames + "'",
            '"' + escaped_delimiter + '"',
            "'" + props.split_strategy + "'",
            str(props.noOfColumns),
            "'" + props.leaveExtraCharLastCol + "'",
            "'" + props.splitColumnPrefix + "'",
            "'" + props.splitColumnSuffix + "'",
            "'" + props.splitRowsColumnName + "'",
        ]
        params = ",".join([param for param in arguments])
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        parametersMap = self.convertToParameterMap(properties.parameters)
        print(f"The name of the parametersMap is {parametersMap}")
        return TextToColumns.TextToColumnsProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            columnNames=parametersMap.get('columnNames').lstrip("'").rstrip("'"),
            delimiter=self._unescape_delimiter(parametersMap.get('delimiter').lstrip('"').rstrip('"')),
            split_strategy=parametersMap.get('split_strategy').lstrip("'").rstrip("'"),
            noOfColumns=int(parametersMap.get("noOfColumns")),
            leaveExtraCharLastCol=parametersMap.get('leaveExtraCharLastCol').lstrip("'").rstrip("'"),
            splitColumnPrefix=parametersMap.get('splitColumnPrefix').lstrip("'").rstrip("'"),
            splitColumnSuffix=parametersMap.get('splitColumnSuffix').lstrip("'").rstrip("'"),
            splitRowsColumnName=parametersMap.get('splitRowsColumnName').lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("columnNames", properties.columnNames),
                MacroParameter("delimiter", properties.delimiter),
                MacroParameter("split_strategy", properties.split_strategy),
                MacroParameter("noOfColumns", str(properties.noOfColumns)),
                MacroParameter(
                    "leaveExtraCharLastCol", properties.leaveExtraCharLastCol
                ),
                MacroParameter("splitColumnPrefix", properties.splitColumnPrefix),
                MacroParameter("splitColumnSuffix", properties.splitColumnSuffix),
                MacroParameter("splitRowsColumnName", properties.splitRowsColumnName),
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
        col_name = self.props.columnNames
        col_expr = col(col_name)
        delimiter = self.props.delimiter.replace("\\t", "\t").replace("\\n", "\n").replace("\\r", "\r")
        original_delimiter = delimiter
        import re
        special_regex_chars = r'\.^$*+?{}[]|()'
        if delimiter in ["\t", "\n", "\r"]:
            split_delimiter = delimiter
        else:
            split_delimiter: SubstituteDisabled = re.escape(delimiter) if any(c in special_regex_chars for c in delimiter) else delimiter

        placeholder = "%%DELIM%%"
        tmp_arr_col = "__split_arr_tmp__"
        tmp_size_col = "__split_arr_size_tmp__"

        if self.props.split_strategy == "splitColumns":
            replaced_col = regexp_replace(col_expr, split_delimiter, placeholder)
            split_array_expr = split(replaced_col, placeholder)
            result_df = in0.withColumn(tmp_arr_col, split_array_expr).withColumn(tmp_size_col, size(col(tmp_arr_col)))

            for i in range(1, self.props.noOfColumns):
                token_col = when(
                    col(tmp_size_col) > i - 1,
                    trim(regexp_replace(col(tmp_arr_col)[i - 1], r'^"|"$', ''))
                ).otherwise(None)
                output_col = f"{self.props.splitColumnPrefix}_{i}_{self.props.splitColumnSuffix}"
                result_df = result_df.withColumn(output_col, token_col)

            last_col_name = f"{self.props.splitColumnPrefix}_{self.props.noOfColumns}_{self.props.splitColumnSuffix}"
            if self.props.leaveExtraCharLastCol == "Leave extra in last column":
                remaining = slice(col(tmp_arr_col), self.props.noOfColumns, col(tmp_size_col))
                last_col = when(
                    col(tmp_size_col) >= self.props.noOfColumns,
                    array_join(remaining, original_delimiter)
                ).otherwise(None)
            else:
                last_col = when(
                    col(tmp_size_col) > self.props.noOfColumns - 1,
                    trim(regexp_replace(col(tmp_arr_col)[self.props.noOfColumns - 1], r'^"|"$', ''))
                ).otherwise(None)

            return result_df.withColumn(last_col_name, last_col).drop(tmp_arr_col, tmp_size_col)

        elif self.props.split_strategy == "splitRows":
            safe_col = when(col_expr.isNull(), lit("")).otherwise(col_expr)
            replaced_col = regexp_replace(safe_col, split_delimiter, placeholder)
            split_array_expr = split(replaced_col, placeholder)
            result_df = in0.withColumn(tmp_arr_col, split_array_expr).withColumn(tmp_size_col, size(col(tmp_arr_col)))

            result_df = result_df.select(
                [c for c in in0.columns if c != col_name] + [explode(col(tmp_arr_col)).alias("col_temp")])
            result_df = result_df.filter((col("col_temp") != "") & col("col_temp").isNotNull())

            cleaned = trim(
                regexp_replace(
                    regexp_replace(col("col_temp"), r'[{}_]', ' '),
                    r'\s+', ' '
                )
            )

            result_df = result_df.withColumn(self.props.splitRowsColumnName, cleaned)
            return result_df.drop("col_temp", tmp_arr_col, tmp_size_col)

        else:
            return in0
