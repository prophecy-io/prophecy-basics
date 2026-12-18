import ast
import dataclasses
import json

import re
from prophecy.cb.server.base.ComponentBuilderBase import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import *
from pyspark.sql.functions import *


class UnionByName(MacroSpec):
    name: str = "UnionByName"
    projectName: str = "prophecy_basics"
    category: str = "Join/Split"
    minNumOfInputPorts: int = 2
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = True
    # Replaced by prophecy_basics.Union (fullMigrate below): hidden from the palette with the new gem designs; its gems
    # still open, generate and run.
    isHidden: bool = True

    def fullMigrate(self, properties: dict) -> dict:
        """This gem as prophecy_basics.Union, with the same rows and columns: by name, all columns;
        allowMissingColumns -> continue quietly, nameBasedUnionOperation -> stop the run; duplicates kept (this gem
        writes UNION ALL). An unknown setting refuses (the editor shows the message)."""
        ops = str(properties.get("missingColumnOps") or "allowMissingColumns").strip("'\"")
        if ops not in ("allowMissingColumns", "nameBasedUnionOperation"):
            raise ValueError(f"This UnionByName has an unknown setting ({ops}).")
        relations = [str(r) for r in (properties.get("relation_name") or [])]
        schemas = [str(s) for s in (properties.get("schemas") or [])]
        # not max(): pyspark.sql.functions shadows it in this module
        count = len(relations) if len(relations) >= len(schemas) else len(schemas)
        slugs = [f"in{i}" for i in range(count)]
        return {
            "component": "Union",
            "projectName": self.projectName,
            "gemVersion": 1,
            "properties": {
                "relation_name": relations,
                "schemas": schemas,
                "slugs": slugs,
                "columnMatch": "name",
                "keepColumns": "all",
                "onMismatch": "ignore" if ops == "allowMissingColumns" else "error",
                "setStackOrder": False,
                "preserveDuplicates": True,
                "addSourceColumn": False,
                "dynamicColumns": False,
            },
        }

    @dataclass(frozen=True)
    class UnionByNameProperties(MacroProperties):
        relation_name: List[str] = field(
            default_factory=list
        )  # labels of upstream nodes
        schemas: List[str] = field(default_factory=list)  # JSON strings, one per port
        missingColumnOps: str = "allowMissingColumns"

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
        return Dialog("Macro").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(allowInputAddOrDelete=True), "content")
            .addColumn(
                StackLayout().addElement(
                    RadioGroup("")
                    .addOption(
                        "Union By Name (No Missing Column)",
                        "nameBasedUnionOperation",
                        ("UnionAll"),
                        ("Union of DataFrames with identical column sets"),
                    )
                    .addOption(
                        "Union By Name (Allow Missing Columns)",
                        "allowMissingColumns",
                        ("UnionAll"),
                        ("Aligns by name; fills missing columns with NULLs"),
                    )
                    .setOptionType("button")
                    .setVariant("large")
                    .setButtonStyle("solid")
                    .bindProperty("missingColumnOps")
                )
            )
        )

    def _extract_schemas(self, component: Component):
        """Return list[str] – one compact JSON blob per input port."""
        schema_blobs = []
        for n, in_port in enumerate(component.ports.inputs, start=1):
            if self._is_empty_schema(in_port.schema):
                raise ValueError(
                    f"Input {n} ({in_port.slug}) has no schema yet. Run or fix the upstream step."
                )
            raw_schema = (json.loads(in_port.schema) if isinstance(in_port.schema, str) else (in_port.schema or {}))
            fields_arr = [
                {
                    "name": f["name"],
                    "dataType": f["dataType"]["type"] if isinstance(f["dataType"], dict) else f["dataType"],
                }
                for f in raw_schema["fields"]
            ]
            schema_blobs.append(json.dumps(fields_arr))
        return schema_blobs

    def _refresh(self, component: Component, context: SqlContext):
        new_props = dataclasses.replace(
            component.properties,
            relation_name=self.get_relation_names(component, context),
            schemas=self._extract_schemas(component),
        )
        return self._with_port_hints(component.bindProperties(new_props))

    def onChange(self, context: SqlContext, oldState: Component, newState: Component):
        return self._refresh(newState, context)

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = f"Union by column name of {self._names(props.relation_name)}"
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.FullOuterJoin,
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

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(UnionByName, self).validate(context, component)
        for i, name in enumerate(component.properties.relation_name or [], start=1):
            if not str(name).strip():
                diagnostics.append(
                    Diagnostic(
                        "component.ports.inputs",
                        f"Input {i} is not connected to a named upstream step. Connect it or remove the input.",
                        SeverityLevelEnum.Error,
                    )
                )
        return diagnostics

    def apply(self, props: UnionByNameProperties) -> str:
        resolved_macro_name = f"{self.projectName}.{self.name}"

        relation_arg = str(props.relation_name)

        schemas_arg = str(props.schemas)

        call = f"{{{{ {resolved_macro_name}({relation_arg}, {schemas_arg}, '{props.missingColumnOps}') }}}}"
        return call

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        pm = self.convertToParameterMap(properties.parameters)

        def _parse_py_literal(raw, default):
            # apply() emits list params as str(<python value>) (single-quoted repr),
            # so the inverse is ast.literal_eval — NOT json.loads
            raw = (raw or "").strip()
            if not raw:
                return default
            try:
                return ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                return default

        return UnionByName.UnionByNameProperties(
            relation_name=_parse_py_literal(pm.get("relation_name", "[]"), []),
            schemas=_parse_py_literal(pm.get("schemas", "[]"), []),
            missingColumnOps=pm.get("missingColumnOps", "nameBasedUnionOperation").lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schemas", json.dumps(properties.schemas)),
                MacroParameter("missingColumnOps", properties.missingColumnOps),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        return self._refresh(component, context)

    def applyPython(self, spark: SparkSession, in0: DataFrame, in1: DataFrame, *inDFs: DataFrame) -> DataFrame:
        _inputs = [in0, in1]
        _inputs.extend(inDFs)

        nonEmptyDf: SubstituteDisabled = [x for x in _inputs if x is not None]
        res: SubstituteDisabled = nonEmptyDf[0]
        rest: SubstituteDisabled = nonEmptyDf[1:]

        if self.props.missingColumnOps == "allowMissingColumns":
            for inDF in rest:
                res = res.unionByName(inDF, allowMissingColumns=True)
        else:
            for inDF in rest:
                res = res.unionByName(inDF)
        return res
