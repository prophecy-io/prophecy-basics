import json
from dataclasses import dataclass, field
from typing import List

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class RefOldCleanse(MacroSpec):
    """Reference gem replaced by another: hidden from the palette, test-only: its pipeline gems are offered RefCleanse instead."""

    name: str = "RefOldCleanse"
    projectName: str = "prophecy_basics"
    category: str = "Transform"
    isHidden: bool = True

    @dataclass(frozen=True)
    class RefOldCleanseProperties(MacroProperties):
        columnsToClean: List[str] = field(default_factory=list)
        trim: bool = False

    def fullMigrate(self, properties: dict) -> dict:
        # The replacement's properties may be of any of its versions: the editor steps them up to its latest.
        return {
            "component": "RefCleanse",
            "projectName": self.projectName,
            "gemVersion": 1,
            "properties": {
                "columnNames": properties.get("columnsToClean", []),
                "trimWhiteSpace": properties.get("trim", False),
            },
        }

    def dialog(self) -> Dialog:
        return Dialog("RefOldCleanse").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(allowInputAddOrDelete=True), "content")
            .addColumn(
                StackLayout()
                .addElement(
                    SchemaColumnsDropdown("Columns")
                    .withMultipleSelection()
                    .bindSchema("component.ports.inputs[0].schema")
                    .bindProperty("columnsToClean")
                )
                .addElement(Checkbox("Trim").bindProperty("trim"))
            )
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        return super().validate(context, component)

    def onChange(
        self, context: SqlContext, oldState: Component, newState: Component
    ) -> Component:
        return newState

    def apply(self, props: RefOldCleanseProperties) -> str:
        return f"{{{{ {self.projectName}.{self.name}({props.columnsToClean}, {str(props.trim).lower()}) }}}}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        params = self.convertToParameterMap(properties.parameters)
        return RefOldCleanse.RefOldCleanseProperties(
            columnsToClean=json.loads(params.get("columnsToClean") or "[]"),
            trim=(params.get("trim") or "false") == "true",
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("columnsToClean", json.dumps(properties.columnsToClean)),
                MacroParameter("trim", str(properties.trim).lower()),
            ],
        )
