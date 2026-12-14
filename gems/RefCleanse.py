import json
from dataclasses import dataclass, field
from typing import List

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class RefCleanse(MacroSpec):
    """
    Test-only reference gem for gem versions and migrations, at version 3. Its saved properties changed shape twice:
      v1 {columnNames, trimWhiteSpace}  ->  v2 {columns, trimWhiteSpace}  ->  v3 {columns, whitespace}
    """

    name: str = "RefCleanse"
    projectName: str = "prophecy_basics"
    category: str = "Transform"
    # The shape of the properties this code reads; a pipeline gem saved at a lower version is offered an upgrade.
    version: int = 3

    @dataclass(frozen=True)
    class RefCleanseProperties(MacroProperties):
        columns: List[str] = field(default_factory=list)
        # keep | trim | collapse
        whitespace: str = "keep"

    # Each step moves saved properties (plain JSON, possibly of an older shape) exactly one version.

    def migrateUp(self, properties: dict, fromVersion: int) -> dict:
        migrated = dict(properties)
        if fromVersion == 1:
            migrated["columns"] = migrated.pop("columnNames", [])
        elif fromVersion == 2:
            trim = migrated.pop("trimWhiteSpace", False)
            migrated["whitespace"] = "trim" if trim else "keep"
        return migrated

    # Runs only while this code is loaded, e.g. to save a pipeline for a project still on an older package.
    def migrateDown(self, properties: dict, fromVersion: int) -> dict:
        migrated = dict(properties)
        if fromVersion == 3:
            # v2 can only trim: collapse becomes trim
            migrated["trimWhiteSpace"] = migrated.pop("whitespace", "keep") != "keep"
        elif fromVersion == 2:
            migrated["columnNames"] = migrated.pop("columns", [])
        return migrated

    def dialog(self) -> Dialog:
        return Dialog("RefCleanse").addElement(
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

    def apply(self, props: RefCleanseProperties) -> str:
        return f"{{{{ {self.projectName}.{self.name}({props.columns}, '{props.whitespace}') }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        params = self.convertToParameterMap(properties.parameters)
        return RefCleanse.RefCleanseProperties(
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
