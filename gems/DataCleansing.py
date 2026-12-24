import ast
import dataclasses
import datetime as dt
import json

import re
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *

# The rules API arrived in ComponentBuilderPython 1.8.88, the atoms of the redesigned dialog (ColumnSelector,
# CleanEmptyValues, Hint, ...) in 1.8.88.dev4. On an older CBP the gem still loads: it is never split or dynamic, and
# the dialog is the one from before the redesign.
try:
    from prophecy.cb.sql.MacroBuilderBase import InputPortRule, PropertyRule, any_of
except ImportError:  # older CBP
    InputPortRule = PropertyRule = any_of = None
try:
    from prophecy.cb.ui.uispec import CleanEmptyValues, ColumnSelector, Hint, ToggleGroup, ToggleOption
    _HAS_REDESIGN_ATOMS = True
except ImportError:  # CBP older than 1.8.88.dev4
    _HAS_REDESIGN_ATOMS = False

# Gem version 2 (the redesign). A saved gem without a version is version 1. apply() picks the call:
#  - version 2 or above: always the named call (every argument by name, escapeTextValue=true), even with no
#    redesign setting set, so the code never goes back to the positional form;
#  - version 1 with any of DC_NEW_FIELDS set (gems saved from 18 Dec 2026, before the version existed): the named call;
#  - version 1 otherwise: the original 19 positional arguments, exactly as before.
# validate and unloadProperties take the same gemVersion and follow the same rule.
# Moving from version 1 to 2 (migrateUp) keeps every setting, but the output can change, on purpose: the named call
# trims spaces after Numbers, Punctuation and Letters are removed, keeps a timestamp's type and offset, and recognises
# more column types as text, number, date or timestamp.
# escapeTextValue=true marks the named form, which is how loadProperties recognises it when the code is read back.

# Empty-value modes. None (an old gem, or a setting never picked) means: what the original flag and value say.
TEXT_MODES = ["leave", "nullToBlank", "blankToNull", "nullToCustom"]
NUMBER_MODES = ["leave", "nullToZero", "zeroToNull", "nullToCustom"]
DATE_MODES = ["leave", "nullToCustom"]

# What a gem dropped on the canvas starts with (the redesigned dialog's defaults); never used to read a saved gem.
DC_NEW_GEM_PROPERTIES = {
    "textEmptyMode": "nullToBlank",
    "numberEmptyMode": "nullToZero",
    "dateEmptyMode": "leave",
    "timeEmptyMode": "leave",
    "trimWhiteSpace": True,
    # Clean every input column, columns added upstream later too ("New input columns" on in the ColumnSelector):
    # excludedColumns a list, columnNames None. A saved gem has no excludedColumns and cleans exactly columnNames.
    "excludedColumns": [],
    "columnNames": None,
}

# The properties added with the redesign; any of them set means the gem writes the named form.
DC_NEW_FIELDS = ["textEmptyMode", "numberEmptyMode", "dateEmptyMode", "timeEmptyMode", "removeInvisibleCharacters",
                 "removeHtmlTags", "lettersToKeep", "numbersToKeep", "punctuationToKeep", "excludedColumns",
                 "removeColumnNullAllRows"]

# Cleaning every column but excludedColumns (a list, even an empty one: new input columns are cleaned too) and "Remove
# columns that are entirely NULL" read the input when the model runs: the input is split into its own table
# (input_relations=[...]) and the output columns depend on the data.
if PropertyRule is not None:
    DC_DYNAMIC_RULE = any_of(PropertyRule("excludedColumns", "exists"),
                             PropertyRule("removeColumnNullAllRows", "==", True))
    DC_SPLIT_INPUT = InputPortRule(ports=[0], kind="table", when=DC_DYNAMIC_RULE)
else:
    DC_DYNAMIC_RULE = None
    DC_SPLIT_INPUT = None


def dc_number_text(value) -> str:
    """The replacement number as written in the macro call: a whole number keeps its integer form (0, not 0.0)."""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def dc_effective_text_mode(props) -> str:
    mode = getattr(props, "textEmptyMode", None)
    if mode:
        return mode
    if not props.replaceNullTextFields:
        return "leave"
    return "nullToBlank" if props.replaceNullTextWith == "" else "nullToCustom"


def dc_effective_number_mode(props) -> str:
    mode = getattr(props, "numberEmptyMode", None)
    if mode:
        return mode
    if not props.replaceNullForNumericFields:
        return "leave"
    return "nullToZero" if props.replaceNullNumericWith == 0 else "nullToCustom"


def dc_effective_date_mode(props) -> str:
    mode = getattr(props, "dateEmptyMode", None)
    if mode:
        return mode
    return "nullToCustom" if props.replaceNullDateFields else "leave"


def dc_effective_time_mode(props) -> str:
    mode = getattr(props, "timeEmptyMode", None)
    if mode:
        return mode
    return "nullToCustom" if props.replaceNullTimeFields else "leave"


def dc_is_set(value) -> bool:
    return value is not None


class DataCleansing(MacroSpec):
    name: str = "DataCleansing"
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
    # The redesign; a saved gem without a version is version 1 (see the top of this file).
    version: int = 2
    newGemProperties = DC_NEW_GEM_PROPERTIES
    isDynamicOutput = DC_DYNAMIC_RULE
    materializedInputPorts = DC_SPLIT_INPUT

    @dataclass(frozen=True)
    class DataCleansingProperties(MacroProperties):
        # properties for the component with default values
        schema: str = ""
        relation_name: List[str] = field(default_factory=list)

        # null check operations
        removeRowNullAllCols: bool = False

        # clean checks
        # None when excludedColumns is a list (every column but those is cleaned)
        columnNames: Optional[List[str]] = field(default_factory=list)
        replaceNullTextFields: bool = False
        replaceNullTextWith: str = "NA"
        replaceNullForNumericFields: bool = False
        # float, not int: Number columns include Decimal and Double columns, so the dialog accepts e.g. 2.5
        replaceNullNumericWith: float = 0
        trimWhiteSpace: bool = False
        removeTabsLineBreaksAndDuplicateWhitespace: bool = False
        allWhiteSpace: bool = False
        cleanLetters: bool = False
        cleanPunctuations: bool = False
        cleanNumbers: bool = False
        modifyCase: str = "keepOriginal"
        replaceNullDateFields: bool = False
        replaceNullDateWith: str = "1970-01-01"
        replaceNullTimeFields: bool = False
        replaceNullTimeWith: str = "1970-01-01 00:00:00.0"

        # Added with the redesign (gem version 2). All None by default and written only when set, so a gem saved
        # before keeps its JSON; None means the original behaviour (the flags and values above).
        textEmptyMode: Optional[str] = None  # leave | nullToBlank | blankToNull | nullToCustom
        numberEmptyMode: Optional[str] = None  # leave | nullToZero | zeroToNull | nullToCustom
        dateEmptyMode: Optional[str] = None  # leave | nullToCustom
        timeEmptyMode: Optional[str] = None  # leave | nullToCustom
        removeInvisibleCharacters: Optional[bool] = None
        removeHtmlTags: Optional[bool] = None
        lettersToKeep: Optional[str] = None
        numbersToKeep: Optional[str] = None
        punctuationToKeep: Optional[str] = None
        # A list (even []): clean every input column except these, columns added upstream later too, and columnNames
        # is None. None: clean exactly columnNames (every gem saved before has only columnNames).
        excludedColumns: Optional[List[str]] = None
        removeColumnNullAllRows: Optional[bool] = None
        # Set by Prophecy's planner when the input is split: one relation per input port. Data Cleansing has one port and
        # the planner sets the list only when a port has a relation, so the entry is always a string. Not
        # Optional[List[Optional[str]]]: Prophecy's property parser can't type an Optional nested in an Optional (None.get)
        # and drops the whole gem from the palette.
        _inputRelations: Optional[List[str]] = None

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
        if not _HAS_REDESIGN_ATOMS:
            return self._legacy_dialog()
        return self._redesigned_dialog()

    # ------------------------------------------------------------------------------------------ dialog
    # Generic atoms: ToggleGroup (segmented control, the Alteryx-parity gems' single choice) for each choice, Switch,
    # TextBox / NumberBox in a Condition, SchemaColumnsDropdown. Nothing is written into the properties until the
    # user changes a control: a ToggleGroup shows its defaultValue while the property is unset.

    @staticmethod
    def _prop(name):
        return PropExpr("component.properties." + name)

    @staticmethod
    def _choice(title, prop, options, default):
        """options: (label, value, tooltip) per segment."""
        segments = [ToggleOption(label, value, tooltip=tooltip) for label, value, tooltip in options]
        return ToggleGroup(title, prop, segments, defaultValue=default)

    @staticmethod
    def _switch(label, prop, hint=None):
        if hint:
            return Switch(label, prop, hint=hint, hintStyle="icon", defaultValue=False)
        return Switch(label, prop, defaultValue=False)

    @staticmethod
    def _space(n):
        # theme spaces: the gem panel shrinks plain px and rem gaps
        return f"var(--var-spaces-x{n})"

    @staticmethod
    def _heading(text):
        return TitleElement(text).setWeight("semiBold").withCompact()

    def _redesigned_dialog(self) -> Dialog:
        space = self._space
        # One reusable base atom for the columns: it reads the first input port's schema itself. A list in
        # excludedColumns (even []) cleans every input column but those, new ones too, and columnNames is then None;
        # excludedColumns None cleans exactly columnNames.
        columns = ColumnSelector(
            "Columns to clean", selectedColumns="columnNames", excludedColumns="excludedColumns",
            description="Each option only touches the column types it fits.",
            allowUnknownColumns=True,
            unknownColumnLabel="New input columns",
            unknownColumnDescription="Columns that appear in the input later are cleaned too.",
            typeGroups=["text", "number", "date", "time"])

        # Data Cleansing's own component: a block per column type that has a picked column, each with the mode and,
        # for NULL to custom, the value. A gem saved before the modes shows the mode its flag and value mean (flag off:
        # Leave as is; text '' or number 0: NULL to blank / NULL to 0; else NULL to custom); only a pick writes a mode.
        empty_values = CleanEmptyValues(
            selectedColumns="columnNames", excludedColumns="excludedColumns",
            textMode="textEmptyMode", textValue="replaceNullTextWith", replaceNullText="replaceNullTextFields",
            numberMode="numberEmptyMode", numberValue="replaceNullNumericWith",
            replaceNullNumber="replaceNullForNumericFields",
            dateMode="dateEmptyMode", dateValue="replaceNullDateWith", replaceNullDate="replaceNullDateFields",
            timeMode="timeEmptyMode", timeValue="replaceNullTimeWith", replaceNullTime="replaceNullTimeFields")
        empty_hint = ("Options for text, number, date and time columns show once columns of that type are selected "
                      "above. Blank means an empty string: a value with no characters at all. A value of only spaces "
                      "is blank too when Spaces at the start and end is on, since trimming runs first.")
        # Both options look at every input column, not only the ones picked in Columns to clean.
        all_columns_hint = "Applies to every input column, including columns not selected in Columns to clean."
        empty = (StackLayout(gap=space(12))
                 .addElement(StackLayout(gap=space(6), direction="horizontal", alignY="center")
                             .addElement(self._heading("Empty values"))
                             .addElement(Hint(empty_hint, color="var(--var-colors-gray500)")))
                 .addElement(StackLayout(gap=space(16))
                             .addElement(empty_values)
                             .addElement(ColumnsLayout(gap=space(16))
                                         .addColumn(self._switch("Remove rows that are entirely NULL",
                                                                 "removeRowNullAllCols", hint=all_columns_hint),
                                                    "1fr")
                                         .addColumn(self._switch("Remove columns that are entirely NULL",
                                                                 "removeColumnNullAllRows", hint=all_columns_hint),
                                                    "1fr"))))

        # a short monospace value box
        def keep_box(flag, title, prop, placeholder):
            box = TextBox(title, prop, placeholder=placeholder).withMono()
            return Condition().ifEqual(self._prop(flag), BooleanExpr(True)).then(
                StackLayout(gap="0", width="13rem").addElement(box))

        remove = (StackLayout(gap=space(12))
                  .addElement(self._heading("Remove from text"))
                  .addElement(StackLayout(gap=space(16))
                              .addElement(ColumnsLayout(gap="1rem")
                                          .addColumn(StackLayout(gap=space(12))
                                                     .addElement(self._switch("Spaces at the start and end",
                                                                              "trimWhiteSpace"))
                                                     .addElement(self._switch("All spaces", "allWhiteSpace"))
                                                     .addElement(self._switch("Invisible characters",
                                                                              "removeInvisibleCharacters",
                                                                              "Zero-width spaces, soft hyphens and "
                                                                              "byte-order marks."))
                                                     .addElement(self._switch("Numbers", "cleanNumbers")), "1fr")
                                          .addColumn(StackLayout(gap=space(12))
                                                     .addElement(self._switch("Tabs, line breaks and repeated spaces",
                                                                              "removeTabsLineBreaksAndDuplicateWhitespace",
                                                                              "Each run becomes a single space."))
                                                     .addElement(self._switch("HTML tags", "removeHtmlTags"))
                                                     .addElement(self._switch("Letters", "cleanLetters"))
                                                     .addElement(self._switch("Punctuation", "cleanPunctuations")),
                                                     "1fr"))
                              .addElement(keep_box("cleanLetters", "Letters to keep", "lettersToKeep", "e.g. abc"))
                              .addElement(keep_box("cleanNumbers", "Digits to keep", "numbersToKeep", "e.g. 0"))
                              .addElement(keep_box("cleanPunctuations", "Punctuation to keep", "punctuationToKeep",
                                                   "e.g. -_"))))

        case = (StackLayout(gap=space(12))
                .addElement(self._heading("Text case"))
                .addElement(self._choice("Change case to", "modifyCase",
                                         [("Leave as is", "keepOriginal", "Text keeps its case."),
                                          ("UPPER CASE", "makeUppercase", "Every letter in upper case."),
                                          ("lower case", "makeLowercase", "Every letter in lower case."),
                                          ("Title Case", "makeTitlecase", "The first letter of each word in upper "
                                                                          "case.")],
                                         "keepOriginal")))

        return Dialog("DataCleansing").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(StackLayout(gap=space(24)).addElement(columns).addElement(empty).addElement(remove)
                       .addElement(case)))

    def _legacy_dialog(self) -> Dialog:
        nullOpCheckBox = ColumnsLayout(gap="1rem", height="100%").addColumn(
            StackLayout(height="100%").addElement(
                Checkbox("Remove rows with null in every column").bindProperty(
                    "removeRowNullAllCols"
                )
            )
        )

        selectCol = (
            SchemaColumnsDropdown("", appearance="minimal")
            .withMultipleSelection()
            .bindSchema("component.ports.inputs[0].schema")
            .bindProperty("columnNames")
        )

        options = ColumnsLayout(gap="1rem", height="100%").addColumn(
            StackLayout(height="100%")
            .addElement(
                Checkbox("Leading and trailing whitespace").bindProperty(
                    "trimWhiteSpace"
                )
            )
            .addElement(
                Checkbox("Tabs, line breaks and duplicate whitespace").bindProperty(
                    "removeTabsLineBreaksAndDuplicateWhitespace"
                )
            )
            .addElement(Checkbox("All whitespace").bindProperty("allWhiteSpace"))
            .addElement(Checkbox("Letters").bindProperty("cleanLetters"))
            .addElement(Checkbox("Numbers").bindProperty("cleanNumbers"))
            .addElement(Checkbox("Punctuations").bindProperty("cleanPunctuations"))
            .addElement(NativeText("Modify case"))
            .addElement(
                SelectBox("")
                .addOption("Keep original", "keepOriginal")
                .addOption("lowercase", "makeLowercase")
                .addOption("UPPERCASE", "makeUppercase")
                .addOption("Title Case", "makeTitlecase")
                .bindProperty("modifyCase")
            )
        )

        # TBD: Need to Remove
        options_to_remove = (
            StackLayout(gap="2em")
            .addElement(NativeText("Remove unwanted characters"))
            .addElement(
                ColumnsLayout(gap="1rem", height="100%")
                .addColumn(
                    Checkbox("Trim whitespace").bindProperty("trimWhiteSpace"), "1fr"
                )
                .addColumn(
                    Checkbox(
                        "Remove tabs, line breaks and duplicate whitespace"
                    ).bindProperty("removeTabsLineBreaksAndDuplicateWhitespace"),
                    "2fr",
                )
                .addColumn(
                    Checkbox("Remove all whitespace").bindProperty("allWhiteSpace"),
                    "1fr",
                )
            )
            .addElement(
                ColumnsLayout(gap="1rem", height="100%")
                .addColumn(
                    Checkbox("Remove letters").bindProperty("cleanLetters"), "1fr"
                )
                .addColumn(
                    Checkbox("Remove punctuation").bindProperty("cleanPunctuations"),
                    "2fr",
                )
                .addColumn(
                    Checkbox("Remove numbers").bindProperty("cleanNumbers"), "1fr"
                )
            )
        )

        return Dialog("DataCleansing").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout()
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(
                                TitleElement("Remove nulls from entire dataset")
                            )
                            .addElement(nullOpCheckBox)
                        )
                    )
                )
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Select columns to clean"))
                            .addElement(selectCol)
                        )
                    )
                )
                .addElement(
                    StepContainer().addElement(
                        Step().addElement(
                            StackLayout(height="100%")
                            .addElement(TitleElement("Clean selected columns"))
                            .addElement(NativeText("Replace null values in column"))
                            .addElement(
                                Checkbox("For string columns").bindProperty(
                                    "replaceNullTextFields"
                                )
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr(
                                        "component.properties.replaceNullTextFields"
                                    ),
                                    BooleanExpr(True),
                                )
                                .then(
                                    TextBox(
                                        "Value to replace String/Text field",
                                        placeholder="NA",
                                    ).bindProperty("replaceNullTextWith"),
                                )
                            )
                            .addElement(
                                Checkbox("For numeric columns").bindProperty(
                                    "replaceNullForNumericFields"
                                )
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr(
                                        "component.properties.replaceNullForNumericFields"
                                    ),
                                    BooleanExpr(True),
                                )
                                .then(
                                    NumberBox(
                                        "Value to replace Numeric field",
                                        placeholder="0",
                                    )
                                    .withMin(-9999999999999999)
                                    .bindProperty("replaceNullNumericWith"),
                                )
                            )
                            .addElement(
                                Checkbox("For Date columns").bindProperty(
                                    "replaceNullDateFields"
                                )
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr(
                                        "component.properties.replaceNullDateFields"
                                    ),
                                    BooleanExpr(True),
                                )
                                .then(
                                    TextBox(
                                        "Value to replace Date field in YYYY-MM-DD format",
                                        placeholder="1970-01-01",
                                    ).bindProperty("replaceNullDateWith"),
                                )
                            )
                            .addElement(
                                Checkbox("For Time columns").bindProperty(
                                    "replaceNullTimeFields"
                                )
                            )
                            .addElement(
                                Condition()
                                .ifEqual(
                                    PropExpr(
                                        "component.properties.replaceNullTimeFields"
                                    ),
                                    BooleanExpr(True),
                                )
                                .then(
                                    TextBox(
                                        "Value to replace Time field in YYYY-MM-DD HH:MM:SS.s format",
                                        placeholder="1970-01-01 00:00:00.0",
                                    ).bindProperty("replaceNullTimeWith"),
                                )
                            )
                            .addElement(NativeText("Remove unwanted characters"))
                            .addElement(options)
                        )
                    )
                )
            )
        )

    def is_valid_date(self, date_string, str_format) -> bool:
        try:
            dt.datetime.strptime(date_string, str_format)
            return True
        except ValueError:
            return False

    @staticmethod
    def _is_number(value) -> bool:
        if value is None or isinstance(value, bool):
            return False
        text = str(value).strip()
        if text.startswith("-"):
            text = text[1:]
        parts = text.split(".")
        return len(parts) <= 2 and all(p.isdigit() for p in parts)

    def validate(self, context: SqlContext, component: Component, gemVersion: int = 1) -> List[Diagnostic]:
        # gemVersion: the saved version, as for apply (missing means 1), so the checks match the call apply writes
        diagnostics = super(DataCleansing, self).validate(context, component)

        if component.properties.columnNames and component.properties.schema:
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

        props = component.properties
        if dc_effective_date_mode(props) == "nullToCustom" and not self.is_valid_date(
            props.replaceNullDateWith, "%Y-%m-%d"
        ):
            diagnostics.append(
                Diagnostic(
                    "component.properties.replaceNullDateFields",
                    "Enter a valid date in YYYY-MM-DD format (e.g., 1970-01-01).",
                    SeverityLevelEnum.Error,
                )
            )

        # with or without fractional seconds: gems saved before keep 1970-01-01 00:00:00.0
        if dc_effective_time_mode(props) == "nullToCustom" and not (
            self.is_valid_date(props.replaceNullTimeWith, "%Y-%m-%d %H:%M:%S")
            or self.is_valid_date(props.replaceNullTimeWith, "%Y-%m-%d %H:%M:%S.%f")
        ):
            diagnostics.append(
                Diagnostic(
                    "component.properties.replaceNullTimeFields",
                    "Enter a valid timestamp in YYYY-MM-DD HH:MM:SS format (e.g., 1970-01-01 00:00:00).",
                    SeverityLevelEnum.Error,
                )
            )

        # checks of the redesigned dialog, for gems that use its settings
        if self._uses_named_form(props, gemVersion):
            if props.textEmptyMode == "nullToCustom" and (props.replaceNullTextWith or "") == "":
                diagnostics.append(Diagnostic("component.properties.replaceNullTextWith",
                                              "Enter the value that replaces NULL in text columns.",
                                              SeverityLevelEnum.Error))
            if dc_effective_number_mode(props) == "nullToCustom" and not self._is_number(props.replaceNullNumericWith):
                diagnostics.append(Diagnostic("component.properties.replaceNullNumericWith",
                                              "Enter the number that replaces NULL in number columns.",
                                              SeverityLevelEnum.Error))
            if not (props.columnNames or props.excludedColumns is not None or props.removeRowNullAllCols
                    or props.removeColumnNullAllRows):
                diagnostics.append(Diagnostic("component.properties.columnNames",
                                              "Select at least one column to clean.", SeverityLevelEnum.Error))
            for name, allowed in [("textEmptyMode", TEXT_MODES), ("numberEmptyMode", NUMBER_MODES),
                                  ("dateEmptyMode", DATE_MODES), ("timeEmptyMode", DATE_MODES)]:
                value = getattr(props, name, None)
                if value is not None and value not in allowed:
                    diagnostics.append(Diagnostic("component.properties." + name,
                                                  f"Unknown option {value!r}.", SeverityLevelEnum.Error))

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
            if props.excludedColumns is not None:
                description = "Cleaned columns: all"
                if props.excludedColumns:
                    description += f" but {self._names(props.excludedColumns)}"
            elif props.columnNames:
                description = f"Cleaned columns: {self._names(props.columnNames)}"
            else:
                description = "Cleaned rows"
            if props.removeRowNullAllCols:
                description += ", all-null rows dropped"
            outputs = [
                dataclasses.replace(
                    port,
                    description=description,
                    icon=PortIconEnum.ArrowNarrowRight,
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

    @staticmethod
    def _uses_named_form(props, gemVersion: int = 1) -> bool:
        """Version 2 or above always writes the named form; version 1 does when any setting added with the redesign
        is set (gems saved before the version existed)."""
        if (gemVersion or 1) >= 2:
            return True
        for name in DC_NEW_FIELDS:
            if getattr(props, name, None) is not None:
                return True
        return False

    def migrateUp(self, properties: dict, fromVersion: int) -> dict:
        """Version 1 to 2 keeps every setting: the redesign only added settings, unset (None) on a version 1 gem.

        The output can change, on purpose: at version 2 the gem writes the named call, which trims spaces after
        Numbers, Punctuation and Letters are removed, keeps a timestamp's type and offset, and recognises more column
        types."""
        return dict(properties)

    def apply(self, props: DataCleansingProperties, gemVersion: int = 1) -> str:
        # gemVersion: the version the gem is saved at (the sandbox passes it to an apply that declares it; an older
        # Prophecy doesn't, so the version 1 rule applies there)
        if self._uses_named_form(props, gemVersion):
            return self._apply_named(props)

        # generate the actual macro call given the component's
        resolved_macro_name = f"{self.projectName}.{self.name}"

        def safe_str(val):
            # Escape backslashes and single quotes so values containing
            # apostrophes remain a valid Jinja string literal in the
            # generated macro call.
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'"

        arguments = [
            str(props.relation_name),
            props.schema,
            safe_str(props.modifyCase),
            str(props.columnNames if props.columnNames is not None else []),
            str(props.replaceNullTextFields).lower(),
            safe_str(props.replaceNullTextWith),
            str(props.replaceNullForNumericFields).lower(),
            dc_number_text(props.replaceNullNumericWith),
            str(props.trimWhiteSpace).lower(),
            str(props.removeTabsLineBreaksAndDuplicateWhitespace).lower(),
            str(props.allWhiteSpace).lower(),
            str(props.cleanLetters).lower(),
            str(props.cleanPunctuations).lower(),
            str(props.cleanNumbers).lower(),
            str(props.removeRowNullAllCols).lower(),
            str(props.replaceNullDateFields).lower(),
            safe_str(props.replaceNullDateWith),
            str(props.replaceNullTimeFields).lower(),
            safe_str(props.replaceNullTimeWith),
        ]

        params = ",".join([param for param in arguments])
        return f"{{{{ {resolved_macro_name}({params}) }}}}"

    @staticmethod
    def _quoted(val) -> str:
        # a Jinja string literal: backslashes and apostrophes escaped
        escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
        return "'" + escaped + "'"

    def _named_arguments(self, props) -> list:
        """(name, Jinja text) of the named form: the original 19 by name, escapeTextValue, then the newer settings
        that are set, then the planner's split input."""
        q = self._quoted
        arguments = [
            ("relation_name", str(list(props.relation_name or []))),
            ("schema", props.schema if props.schema else "[]"),
            ("modifyCase", q(props.modifyCase)),
            ("columnNames", str(list(props.columnNames or []))),
            ("replaceNullTextFields", str(props.replaceNullTextFields).lower()),
            ("replaceNullTextWith", q(props.replaceNullTextWith)),
            ("replaceNullForNumericFields", str(props.replaceNullForNumericFields).lower()),
            ("replaceNullNumericWith", dc_number_text(props.replaceNullNumericWith)),
            ("trimWhiteSpace", str(props.trimWhiteSpace).lower()),
            ("removeTabsLineBreaksAndDuplicateWhitespace",
             str(props.removeTabsLineBreaksAndDuplicateWhitespace).lower()),
            ("allWhiteSpace", str(props.allWhiteSpace).lower()),
            ("cleanLetters", str(props.cleanLetters).lower()),
            ("cleanPunctuations", str(props.cleanPunctuations).lower()),
            ("cleanNumbers", str(props.cleanNumbers).lower()),
            ("removeRowNullAllCols", str(props.removeRowNullAllCols).lower()),
            ("replaceNullDateFields", str(props.replaceNullDateFields).lower()),
            ("replaceNullDateWith", q(props.replaceNullDateWith)),
            ("replaceNullTimeFields", str(props.replaceNullTimeFields).lower()),
            ("replaceNullTimeWith", q(props.replaceNullTimeWith)),
            ("escapeTextValue", "true"),
        ]
        for name in ["textEmptyMode", "numberEmptyMode", "dateEmptyMode", "timeEmptyMode",
                     "lettersToKeep", "numbersToKeep", "punctuationToKeep"]:
            value = getattr(props, name, None)
            if value is not None:
                arguments.append((name, q(value)))
        for name in ["removeInvisibleCharacters", "removeHtmlTags", "removeColumnNullAllRows"]:
            value = getattr(props, name, None)
            if value is not None:
                arguments.append((name, str(bool(value)).lower()))
        if props.excludedColumns is not None:
            arguments.append(("excludedColumns", str(list(props.excludedColumns))))
        return arguments

    @staticmethod
    def _relation_text(relation) -> str:
        if relation is None or str(relation).strip() == "":
            return "none"
        return str(relation)

    def _apply_named(self, props) -> str:
        arguments = [name + "=" + text for name, text in self._named_arguments(props)]
        if props._inputRelations:
            relations = [self._relation_text(r) for r in props._inputRelations]
            arguments.append("input_relations=[" + ", ".join(relations) + "]")
        return "{{ " + self.projectName + "." + self.name + "(" + ", ".join(arguments) + ") }}"

    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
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

        def _unquote(raw: str, default: str = "") -> str:
            # Strip the surrounding single quotes emitted by apply() and
            # reverse its backslash/apostrophe escaping.
            if raw is None or raw == "":
                return default
            if len(raw) >= 2 and raw.startswith("'") and raw.endswith("'"):
                raw = raw[1:-1]
            return raw.replace("\\'", "'").replace("\\\\", "\\")

        def _bool(name: str) -> bool:
            return (parametersMap.get(name) or "").lower() == "true"

        # Keep integral values as int so the generated code round-trips
        # without rewriting e.g. 0 as 0.0.
        numeric_with = float(_unquote(parametersMap.get("replaceNullNumericWith"), "0") or "0")
        if numeric_with.is_integer():
            numeric_with = int(numeric_with)

        named = self._load_named_settings(parametersMap)
        # every column but excludedColumns: the state keeps no column list (the call writes columnNames=[])
        column_names = (None if named.get("excludedColumns") is not None
                        else _parse_py_literal(parametersMap.get("columnNames"), []))

        return DataCleansing.DataCleansingProperties(
            relation_name=_parse_py_literal(parametersMap.get("relation_name"), []),
            schema=parametersMap.get("schema") or "",
            modifyCase=_unquote(parametersMap.get("modifyCase"), "keepOriginal") or "keepOriginal",
            columnNames=column_names,
            replaceNullTextFields=_bool("replaceNullTextFields"),
            replaceNullTextWith=_unquote(parametersMap.get("replaceNullTextWith"), "NA"),
            replaceNullForNumericFields=_bool("replaceNullForNumericFields"),
            replaceNullNumericWith=numeric_with,
            trimWhiteSpace=_bool("trimWhiteSpace"),
            removeTabsLineBreaksAndDuplicateWhitespace=_bool(
                "removeTabsLineBreaksAndDuplicateWhitespace"
            ),
            allWhiteSpace=_bool("allWhiteSpace"),
            cleanLetters=_bool("cleanLetters"),
            cleanPunctuations=_bool("cleanPunctuations"),
            cleanNumbers=_bool("cleanNumbers"),
            removeRowNullAllCols=_bool("removeRowNullAllCols"),
            replaceNullDateFields=_bool("replaceNullDateFields"),
            replaceNullDateWith=_unquote(parametersMap.get("replaceNullDateWith"), "1970-01-01"),
            replaceNullTimeFields=_bool("replaceNullTimeFields"),
            replaceNullTimeWith=_unquote(
                parametersMap.get("replaceNullTimeWith"), "1970-01-01 00:00:00.0"
            ),
            **named,
        )

    @staticmethod
    def _load_named_settings(parametersMap) -> dict:
        """The settings only the named form writes: escapeTextValue is written by the named form
        alone, so its presence means the code is the named form. Absent settings stay None."""
        def text(name):
            raw = (parametersMap.get(name) or "").strip()
            if raw == "":
                return None
            if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in "'\"":
                raw = raw[1:-1]
            return raw.replace("\\'", "'").replace("\\\\", "\\")

        def flag(name):
            raw = (parametersMap.get(name) or "").strip().lower()
            if raw == "":
                return None
            return raw == "true"

        def names(name):
            raw = (parametersMap.get(name) or "").strip()
            if raw == "":
                return None
            try:
                value = ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                return None
            return [str(v) for v in value] if isinstance(value, (list, tuple)) else None

        settings = {}
        for name in ["textEmptyMode", "numberEmptyMode", "dateEmptyMode", "timeEmptyMode",
                     "lettersToKeep", "numbersToKeep", "punctuationToKeep"]:
            settings[name] = text(name)
        for name in ["removeInvisibleCharacters", "removeHtmlTags", "removeColumnNullAllRows"]:
            settings[name] = flag(name)
        settings["excludedColumns"] = names("excludedColumns")
        return settings

    def unloadProperties(self, properties: PropertiesType, gemVersion: int = 1) -> MacroProperties:
        # Convert component's state to default macro property representation. gemVersion: the saved version, as for
        # apply (missing means 1), so this fallback call has the same form as the code apply writes
        if self._uses_named_form(properties, gemVersion):
            return BasicMacroProperties(
                macroName=self.name,
                projectName=self.projectName,
                parameters=[MacroParameter(name, text) for name, text in self._named_arguments(properties)],
            )
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("modifyCase", properties.modifyCase),
                MacroParameter("columnNames", json.dumps(properties.columnNames if properties.columnNames is not None
                                                         else [])),
                MacroParameter(
                    "replaceNullTextFields",
                    str(properties.replaceNullTextFields).lower(),
                ),
                MacroParameter("replaceNullTextWith", properties.replaceNullTextWith),
                MacroParameter(
                    "replaceNullForNumericFields",
                    str(properties.replaceNullForNumericFields).lower(),
                ),
                MacroParameter(
                    "replaceNullNumericWith", dc_number_text(properties.replaceNullNumericWith)
                ),
                MacroParameter(
                    "trimWhiteSpace", str(properties.trimWhiteSpace).lower()
                ),
                MacroParameter(
                    "removeTabsLineBreaksAndDuplicateWhitespace",
                    str(properties.removeTabsLineBreaksAndDuplicateWhitespace).lower(),
                ),
                MacroParameter("allWhiteSpace", str(properties.allWhiteSpace).lower()),
                MacroParameter("cleanLetters", str(properties.cleanLetters).lower()),
                MacroParameter(
                    "cleanPunctuations", str(properties.cleanPunctuations).lower()
                ),
                MacroParameter("cleanNumbers", str(properties.cleanNumbers).lower()),
                MacroParameter(
                    "removeRowNullAllCols", str(properties.removeRowNullAllCols).lower()
                ),
                MacroParameter(
                    "replaceNullDateFields",
                    str(properties.replaceNullDateFields).lower(),
                ),
                MacroParameter("replaceNullDateWith", properties.replaceNullDateWith),
                MacroParameter(
                    "replaceNullTimeFields",
                    str(properties.replaceNullTimeFields).lower(),
                ),
                MacroParameter("replaceNullTimeWith", properties.replaceNullTimeWith),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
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
        remove_row_null_all_cols = self.props.removeRowNullAllCols
        cleansing_columns = list(self.props.columnNames or [])
        replace_null_text_fields = self.props.replaceNullTextFields
        replace_null_text_with = self.props.replaceNullTextWith
        replace_null_numeric_fields = self.props.replaceNullForNumericFields
        replace_null_numeric_with = self.props.replaceNullNumericWith
        trim_whitespace = self.props.trimWhiteSpace
        remove_tabs_linebreaks = self.props.removeTabsLineBreaksAndDuplicateWhitespace
        all_whitespace = self.props.allWhiteSpace
        clean_letters = self.props.cleanLetters
        clean_punctuations = self.props.cleanPunctuations
        clean_numbers = self.props.cleanNumbers
        modify_case = self.props.modifyCase
        replace_null_date_fields = self.props.replaceNullDateFields
        replace_null_date_with = self.props.replaceNullDateWith
        replace_null_time_fields = self.props.replaceNullTimeFields
        replace_null_time_with = self.props.replaceNullTimeWith

        if remove_row_null_all_cols:
            result_df = in0.na.drop(how="all")
        else:
            result_df = in0

        all_expressions = []
        
        for col_name in result_df.columns:
            if col_name in cleansing_columns:
                col_type = result_df.schema[col_name].dataType
                if isinstance(col_type, StringType):
                    col_expr = col(col_name)
                    if replace_null_text_fields:
                        col_expr = coalesce(col_expr, lit(replace_null_text_with))

                    if trim_whitespace:
                        col_expr = trim(col_expr)

                    if remove_tabs_linebreaks:
                        col_expr = regexp_replace(col_expr, r'\s+', ' ')

                    if all_whitespace:
                        col_expr = regexp_replace(col_expr, r'\s+', '')

                    if clean_letters:
                        col_expr = regexp_replace(col_expr, r'[A-Za-z]', '')

                    if clean_punctuations:
                        col_expr = regexp_replace(col_expr, r'[^\w\s]', '')

                    if clean_numbers:
                        col_expr = regexp_replace(col_expr, r'\d+', '')

                    if modify_case == "makeLowercase":
                        col_expr = lower(col_expr)
                    elif modify_case == "makeUppercase":
                        col_expr = upper(col_expr)
                    elif modify_case == "makeTitlecase":
                        col_expr = initcap(col_expr)

                    all_expressions.append(col_expr.alias(col_name))

                elif isinstance(col_type, (IntegerType, FloatType, DoubleType, LongType, ShortType, ByteType, DecimalType)):
                    col_expr = col(col_name)

                    if replace_null_numeric_fields:
                        col_expr = coalesce(col_expr, lit(replace_null_numeric_with).cast(col_type))
                    
                    all_expressions.append(col_expr.alias(col_name))
                    
                elif isinstance(col_type, DateType):
                    col_expr = col(col_name)

                    if replace_null_date_fields:
                        col_expr = coalesce(col_expr, to_date(lit(replace_null_date_with))).cast(DateType())
                    
                    all_expressions.append(col_expr.alias(col_name))
                    
                elif isinstance(col_type, TimestampType):
                    col_expr = col(col_name)

                    if replace_null_time_fields:
                        col_expr = coalesce(col_expr, to_timestamp(lit(replace_null_time_with))).cast(TimestampType())
                    
                    all_expressions.append(col_expr.alias(col_name))
                else:
                    all_expressions.append(col(col_name))
            else:
                all_expressions.append(col(col_name))
        
        result_df = result_df.select(*all_expressions)

        return result_df

    def applyPythonV2(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        # PySpark for a gem at version 2 or above: applyPython above stays as it was for version 1 gems.
        # Self-contained on purpose: the generated PySpark carries this method alone.
        props = self.props
        text_mode = props.textEmptyMode
        if not text_mode:
            if not props.replaceNullTextFields:
                text_mode = "leave"
            elif props.replaceNullTextWith == "":
                text_mode = "nullToBlank"
            else:
                text_mode = "nullToCustom"
        number_mode = props.numberEmptyMode
        if not number_mode:
            if not props.replaceNullForNumericFields:
                number_mode = "leave"
            elif props.replaceNullNumericWith == 0:
                number_mode = "nullToZero"
            else:
                number_mode = "nullToCustom"
        date_mode = props.dateEmptyMode
        if not date_mode:
            date_mode = "leave"
            if props.replaceNullDateFields:
                date_mode = "nullToCustom"
        time_mode = props.timeEmptyMode
        if not time_mode:
            time_mode = "leave"
            if props.replaceNullTimeFields:
                time_mode = "nullToCustom"

        letters_keep = props.lettersToKeep or ""
        numbers_keep = props.numbersToKeep or ""
        punctuation_keep = props.punctuationToKeep or ""

        # 1) rows that are entirely NULL in the input are removed first, and the columns that are, are noted
        result_df = in0
        if props.removeRowNullAllCols:
            result_df = result_df.na.drop(how="all")
        total = 0
        null_columns = []
        if props.removeColumnNullAllRows and len(result_df.columns) > 0:
            counts = result_df.agg(*[count(col(c)).alias(c) for c in result_df.columns]).collect()[0].asDict()
            total = result_df.count()
            if total > 0:
                for c in result_df.columns:
                    if counts[c] == 0:
                        null_columns.append(c)

        # 2) the columns to clean
        if props.excludedColumns is not None:
            excluded = []
            for c in props.excludedColumns or []:
                excluded.append(c.lower())
            cleansing_columns = []
            for c in result_df.columns:
                if c.lower() not in excluded:
                    cleansing_columns.append(c)
        else:
            cleansing_columns = list(props.columnNames or [])

        def class_without(chars, keep):
            out = ""
            for ch in chars:
                if ch not in keep:
                    out = out + ch
            return out

        def class_escape(keep):
            out = ""
            for ch in keep:
                if ch.isalnum():
                    out = out + ch
                else:
                    out = out + "\\" + ch
            return out

        all_expressions = []
        for col_name in result_df.columns:
            if col_name not in cleansing_columns:
                all_expressions.append(col(col_name))
                continue
            col_type = result_df.schema[col_name].dataType
            col_expr = col(col_name)
            if isinstance(col_type, StringType):
                if text_mode == "nullToBlank":
                    col_expr = coalesce(col_expr, lit(""))
                elif text_mode == "nullToCustom":
                    col_expr = coalesce(col_expr, lit(props.replaceNullTextWith))
                if props.removeHtmlTags:
                    col_expr = regexp_replace(col_expr, r"<[^>]*>", "")
                if props.removeInvisibleCharacters:
                    col_expr = regexp_replace(col_expr, r"[\u200B\u200C\u200D\u00AD\uFEFF]", "")
                if props.trimWhiteSpace:
                    col_expr = trim(col_expr)
                if props.removeTabsLineBreaksAndDuplicateWhitespace:
                    col_expr = regexp_replace(col_expr, r"\s+", " ")
                if props.allWhiteSpace:
                    col_expr = regexp_replace(col_expr, r"\s+", "")
                if props.cleanLetters:
                    letters = class_without("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", letters_keep)
                    if letters != "":
                        col_expr = regexp_replace(col_expr, "[" + letters + "]", "")
                if props.cleanPunctuations:
                    col_expr = regexp_replace(col_expr, r"[^\w\s" + class_escape(punctuation_keep) + "]", "")
                if props.cleanNumbers:
                    digits = class_without("0123456789", numbers_keep)
                    if digits != "":
                        col_expr = regexp_replace(col_expr, "[" + digits + "]+", "")
                if props.modifyCase == "makeLowercase":
                    col_expr = lower(col_expr)
                elif props.modifyCase == "makeUppercase":
                    col_expr = upper(col_expr)
                elif props.modifyCase == "makeTitlecase":
                    col_expr = initcap(col_expr)
                if text_mode == "blankToNull":
                    col_expr = when(col_expr == "", lit(None).cast(StringType())).otherwise(col_expr)
                all_expressions.append(col_expr.alias(col_name))
            elif isinstance(col_type, (IntegerType, FloatType, DoubleType, LongType, ShortType, ByteType, DecimalType)):
                if number_mode == "nullToZero":
                    col_expr = coalesce(col_expr, lit(0).cast(col_type))
                elif number_mode == "nullToCustom":
                    col_expr = coalesce(col_expr, lit(props.replaceNullNumericWith).cast(col_type))
                elif number_mode == "zeroToNull":
                    col_expr = when(col_expr == 0, lit(None).cast(col_type)).otherwise(col_expr)
                all_expressions.append(col_expr.alias(col_name))
            elif isinstance(col_type, DateType):
                if date_mode == "nullToCustom":
                    col_expr = coalesce(col_expr, to_date(lit(props.replaceNullDateWith))).cast(DateType())
                all_expressions.append(col_expr.alias(col_name))
            elif isinstance(col_type, TimestampType) or type(col_type).__name__ == "TimestampNTZType":
                # every timestamp (TIMESTAMP and TIMESTAMP_NTZ) is a time column and keeps its own type
                if time_mode == "nullToCustom":
                    col_expr = coalesce(col_expr, to_timestamp(lit(props.replaceNullTimeWith)).cast(col_type))
                all_expressions.append(col_expr.alias(col_name))
            else:
                all_expressions.append(col(col_name))

        result_df = result_df.select(*all_expressions)

        # 3) Blank to NULL and 0 to NULL turn values into NULL: with one of them on, the columns and the rows that are
        #    entirely NULL once cleaned are removed too. When every column would go, no column is removed.
        makes_nulls = text_mode == "blankToNull" or number_mode == "zeroToNull"
        if total > 0:
            if makes_nulls:
                counts = result_df.agg(*[count(col(c)).alias(c) for c in result_df.columns]).collect()[0].asDict()
                for c in result_df.columns:
                    if counts[c] == 0 and c not in null_columns:
                        null_columns.append(c)
            if len(null_columns) < len(result_df.columns):
                kept = []
                for c in result_df.columns:
                    if c not in null_columns:
                        kept.append(c)
                result_df = result_df.select(*[col(c) for c in kept])
        if props.removeRowNullAllCols and makes_nulls and len(result_df.columns) > 0:
            has_value = lit(False)
            for c in result_df.columns:
                has_value = has_value | col(c).isNotNull()
            result_df = result_df.filter(has_value)

        return result_df
