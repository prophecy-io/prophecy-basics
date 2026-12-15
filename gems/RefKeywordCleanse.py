import json
from dataclasses import dataclass, field
from typing import List

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class RefKeywordCleanse(MacroSpec):
    """
    Test-only reference gem for version-based code generation, at version 2. Its saved properties never changed shape,
    only the call it generates: v1 passes positional arguments, v2 keyword arguments. So it needs no migrateUp: a
    pipeline gem saved at v1 keeps generating the v1 call until the user upgrades it, which only moves it to v2.
    """

    name: str = "RefKeywordCleanse"
    projectName: str = "prophecy_basics"
    category: str = "Transform"
    version: int = 2

    @dataclass(frozen=True)
    class RefKeywordCleanseProperties(MacroProperties):
        columns: List[str] = field(default_factory=list)
        # keep | trim | collapse
        whitespace: str = "keep"

    def dialog(self) -> Dialog:
        return Dialog("RefKeywordCleanse").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(allowInputAddOrDelete=True), "content")
            .addColumn(
                StackLayout()
                .addElement(
                    SchemaColumnsDropdown("Columns")
                    .withMultipleSelection()
                    .bindSchema("component.ports.inputs[0].schema")
                    .bindProperty("columns")
                )
                .addElement(
                    SelectBox("Whitespace")
                    .addOption("Keep", "keep")
                    .addOption("Trim", "trim")
                    .addOption("Collapse", "collapse")
                    .bindProperty("whitespace")
                )
            )
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        return super().validate(context, component)

    def onChange(
        self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        return newState

    # gemVersion: the version the pipeline gem was saved at (1 when it has none). Declaring the parameter is what makes
    # the editor pass it; a gem without it is called with the properties only.
    def apply(self, props: RefKeywordCleanseProperties, gemVersion: int = 1) -> str:
        if gemVersion < 2:
            return f"{{{{ {self.projectName}.{self.name}({props.columns}, '{props.whitespace}') }}}}"
        return f"{{{{ {self.projectName}.{self.name}(columns={props.columns}, whitespace='{props.whitespace}') }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        params = self.convertToParameterMap(properties.parameters)
        return RefKeywordCleanse.RefKeywordCleanseProperties(
            columns=json.loads(params.get("columns") or "[]"),
            whitespace=(params.get("whitespace") or "'keep'").strip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("columns", json.dumps(properties.columns)),
                MacroParameter("whitespace", f"'{properties.whitespace}'"),
            ],
        )
