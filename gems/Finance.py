import ast
import dataclasses
import json

import re
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
from pyspark.sql import SparkSession, DataFrame


class Finance(MacroSpec):
    name: str = "Finance"
    projectName: str = "prophecy_basics"
    category: str = "Transform"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        ProviderTypeEnum.ProphecyManaged
    ]
    dependsOnUpstreamSchema: bool = True

    @dataclass(frozen=True)
    class FinanceProperties(MacroProperties):
        # Component wiring, not user facing.
        relation_name: List[str] = field(default_factory=list)
        schema: str = ""

        # Used by every function.
        functionType: str = "FV"
        outputColumn: str = "finance_result"

        # Time-value-of-money inputs. Each of FV / PV / PMT / NPER solves for one
        # of these, so the function that owns a value never asks for it.
        rateCol: str = ""          # FV, PV, PMT, NPER + discount rate for NPV, XNPV
        nperCol: str = ""          # FV, PV, PMT, Rate
        pmtCol: str = ""           # FV, PV, NPER, Rate
        pvCol: str = ""            # FV, PMT, NPER, Rate
        fvCol: str = ""            # PV, PMT, NPER, Rate
        paymentType: str = "0"     # FV, PV, PMT, NPER, Rate

        # CAGR.
        beginValueCol: str = ""
        endValueCol: str = ""
        periodsCol: str = ""

        # Interest-rate conversion.
        nominalRateCol: str = ""   # EffectiveRate
        effectRateCol: str = ""    # NominalRate
        nperyCol: str = ""         # EffectiveRate, NominalRate

        # FVSchedule.
        principalCol: str = ""

        # MIRR, MXIRR.
        financeRateCol: str = ""
        reinvestRateCol: str = ""

        # Multi-column series.
        valueColumns: List[str] = field(default_factory=list)  # NPV, XNPV, FVSchedule, IRR, MIRR, MXIRR, XIRR
        dateColumns: List[str] = field(default_factory=list)   # XNPV, XIRR, MXIRR

        # Bisection solver knobs for the iterative functions: IRR, Rate, XIRR.
        # Blank means the macro's own defaults (-0.99 / 10 / 60 iterations).
        loBoundCol: str = ""
        hiBoundCol: str = ""
        nIterCol: str = ""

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

    # Help text shown under the function picker. Formulas are written with the same
    # field names the dialog shows, and every example is reproducible against the
    # matching branch in macros/Finance.sql.
    FUNCTION_TIPS = {
        "CAGR":
            "**Compound Annual Growth Rate** — the steady per-period rate that grows a starting"
            " amount into an ending amount."
            "\n"
            "- Formula: `(Ending Value / Beginning Value) ^ (1 / Periods) - 1`"
            "\n"
            "- Example: Beginning Value `10000`, Ending Value `19000`, Periods `5`"
            " gives `0.1370`, meaning 13.70% growth a year",
        "EffectiveRate":
            "**Effective Annual Interest Rate** — the rate you actually earn over a year once"
            " compounding inside the year is counted."
            "\n"
            "- Formula: `(1 + Nominal Rate / Times Compounded per Year) ^ Times Compounded per Year - 1`"
            "\n"
            "- Example: Nominal Rate `0.12` compounded monthly, so Times Compounded per Year `12`,"
            " gives `0.126825`, meaning 12.68% a year",
        "FV":
            "**Future Value** — what an investment grows to after a number of periods, counting"
            " both the starting balance and a repeating payment."
            "\n"
            "- Formula: `-(Present Value * (1 + Rate) ^ Number of Periods"
            " + Payment * (1 + Rate * Type) * ((1 + Rate) ^ Number of Periods - 1) / Rate)`"
            "\n"
            "- Example: Rate `0.05`, Number of Periods `10`, Payment `-100`, Present Value `-1000`"
            " gives `2886.68`"
            "\n"
            "- Sign convention: money you pay out is negative, money you receive is positive",
        "FVSchedule":
            "**Future Value Schedule** — grows a starting amount through a series of different"
            " rates, taking one rate from each selected column."
            "\n"
            "- Formula: `Principal * (1 + first rate) * (1 + second rate) * ...`"
            "\n"
            "- Example: Principal `1000` with rate columns holding `0.05`, `0.06` and `0.07`"
            " gives `1190.91`",
        "IRR":
            "**Internal Rate of Return** — the rate at which a series of cash flows breaks even,"
            " that is, the rate that discounts them to a total of zero."
            "\n"
            "- Formula: finds the rate where"
            " `first flow + second flow / (1 + rate) ^ 1 + third flow / (1 + rate) ^ 2 + ... = 0`"
            "\n"
            "- The first selected column is the flow at time zero, usually the initial investment"
            "\n"
            "- Example: cash-flow columns holding `-1000`, `500`, `500` and `500`"
            " gives about `0.234`, meaning a 23.4% return"
            "\n"
            "- The flows must switch between negative and positive at least once, or there is no"
            " break-even rate to find",
        "MIRR":
            "**Modified Internal Rate of Return** — like IRR, but you say what rate the money"
            " coming in earns and what rate the money going out costs."
            "\n"
            "- Formula:"
            " `(value of inflows grown at Reinvest Rate / value of outflows discounted at Finance Rate)"
            " ^ (1 / number of periods) - 1`"
            "\n"
            "- Example: cash-flow columns holding `-1000`, `400`, `500` and `600`, with Finance Rate"
            " `0.10` and Reinvest Rate `0.12`, gives about `0.1845`",
        "MXIRR":
            "**Calendar-Aligned Modified Internal Rate of Return** — MIRR that spaces the cash"
            " flows by their real dates rather than treating them as evenly spaced periods."
            "\n"
            "- Pick the same number of Date columns as Cash-flow columns, in matching order."
            " The earliest date is the starting point everything else is measured from, and a"
            " year counts as 365 days"
            "\n"
            "- Example: `-1000` dated `2024-01-01` and `1200` dated `2025-01-01`, with Finance Rate"
            " `0.10` and Reinvest Rate `0.12`, gives about `0.199`",
        "NominalRate":
            "**Nominal Annual Interest Rate** — the quoted, advertised rate that works out to a"
            " given effective rate once it compounds during the year. The reverse of EffectiveRate."
            "\n"
            "- Formula:"
            " `Times Compounded per Year * ((1 + Effective Rate) ^ (1 / Times Compounded per Year) - 1)`"
            "\n"
            "- Example: Effective Rate `0.126825` with Times Compounded per Year `12` gives `0.12`,"
            " meaning a quoted rate of 12%",
        "NPER":
            "**Number of Compounding Periods** — how many periods it takes to pay a loan off, or to"
            " reach a target balance, at a fixed rate."
            "\n"
            "- Formula: `ln((Payment * (1 + Rate * Type) - Future Value * Rate)"
            " / (Payment * (1 + Rate * Type) + Present Value * Rate)) / ln(1 + Rate)`"
            "\n"
            "- Example: Rate `0.05`, Payment `-1295.05`, Present Value `10000`, Future Value `0`"
            " gives `10` periods"
            "\n"
            "- Sign convention: money you pay out is negative, money you receive is positive",
        "NPV":
            "**Net Present Value** — what a series of future cash flows is worth in today's money."
            "\n"
            "- Formula: `first flow / (1 + Discount Rate) ^ 1 + second flow / (1 + Discount Rate) ^ 2 + ...`,"
            " one term per selected column"
            "\n"
            "- The first selected column is treated as one period in the future, not as today"
            "\n"
            "- Example: Discount Rate `0.10` with cash-flow columns holding `100`, `200` and `300`"
            " gives `481.59`",
        "PMT":
            "**Periodic Payment** — the fixed amount due each period to pay off a loan, or to reach"
            " a target balance, over a set number of periods."
            "\n"
            "- Formula: `-(Present Value * (1 + Rate) ^ Number of Periods + Future Value)"
            " / ((1 + Rate * Type) * ((1 + Rate) ^ Number of Periods - 1) / Rate)`"
            "\n"
            "- Example: Rate `0.05`, Number of Periods `10`, Present Value `10000`, Future Value `0`"
            " gives `-1295.05`, that is, you pay 1295.05 a period"
            "\n"
            "- Sign convention: money you pay out is negative, money you receive is positive",
        "PV":
            "**Present Value** — what a future amount plus a run of repeating payments is worth in"
            " today's money."
            "\n"
            "- Formula: `-(Future Value"
            " + Payment * (1 + Rate * Type) * ((1 + Rate) ^ Number of Periods - 1) / Rate)"
            " / (1 + Rate) ^ Number of Periods`"
            "\n"
            "- Example: Rate `0.05`, Number of Periods `10`, Payment `-100`, Future Value `0`"
            " gives `772.17`"
            "\n"
            "- Sign convention: money you pay out is negative, money you receive is positive",
        "Rate":
            "**Interest Rate per Period** — the rate being charged or earned, worked backwards from"
            " a known payment, balance and term."
            "\n"
            "- Formula: finds the rate where `Present Value * (1 + rate) ^ Number of Periods"
            " + Payment * (1 + rate * Type) * ((1 + rate) ^ Number of Periods - 1) / rate"
            " + Future Value = 0`"
            "\n"
            "- Example: Number of Periods `10`, Payment `-1295.05`, Present Value `10000`,"
            " Future Value `0` gives `0.05`, meaning 5% a period"
            "\n"
            "- Widen the solver bounds below if you expect a rate outside `-0.99` to `10`",
        "XIRR":
            "**Calendar-Aligned Internal Rate of Return** — IRR that spaces the cash flows by their"
            " real dates rather than treating them as evenly spaced periods."
            "\n"
            "- Pick the same number of Date columns as Cash-flow columns, in matching order."
            " The earliest date is the starting point everything else is measured from, and a"
            " year counts as 365 days"
            "\n"
            "- Example: `-1000` dated `2024-01-01` and `1100` dated `2024-12-31`, which is 365 days"
            " later, gives `0.10`, meaning a 10% annual return",
        "XNPV":
            "**Calendar-Aligned Net Present Value** — NPV that discounts each cash flow by its real"
            " date rather than by an evenly spaced period number."
            "\n"
            "- Formula: add up"
            " `each flow / (1 + Discount Rate) ^ (days after the earliest date / 365)`"
            "\n"
            "- Pick the same number of Date columns as Cash-flow columns, in matching order"
            "\n"
            "- Example: Discount Rate `0.10` with `-1000` dated `2024-01-01` and `1100` dated"
            " `2024-12-31` gives `0.00`, so the deal exactly breaks even at 10%",
    }

    def dialog(self) -> Dialog:
        def boxed(*elements):
            # Groups elements into one bordered card, like the TextToColumns dialog.
            stack = StackLayout(height="100%")
            for e in elements:
                stack = stack.addElement(e)
            return StepContainer().addElement(Step().addElement(stack))

        def when(fnval, element):
            return (Condition()
                    .ifEqual(PropExpr("component.properties.functionType"), StringExpr(fnval))
                    .then(element))

        def cond(fnval, *elements):
            # One outer border per function; the controls inside carry their own.
            return when(fnval, boxed(TitleElement("Function Parameters"), *elements))

        def tips(fnval):
            return when(fnval, AlertBox(
                variant="success",
                _children=[Markdown(self.FUNCTION_TIPS[fnval])],
            ))

        def colpick(label, prop):
            return (SchemaColumnsDropdown(label)
                    .bindSchema("component.ports.inputs[0].schema")
                    .bindProperty(prop)
                    .showErrorsFor(prop))

        def colsdd(label, prop):
            return (SchemaColumnsDropdown(label)
                    .withMultipleSelection()
                    .bindSchema("component.ports.inputs[0].schema")
                    .bindProperty(prop)
                    .showErrorsFor(prop))

        def tb(label, ph, prop):
            return TextBox(label).bindPlaceholder(ph).bindProperty(prop)

        def solver_fields():
            return [
                TitleElement("Bisection solver (optional)"),
                ColumnsLayout(gap="1rem", height="100%")
                .addColumn(tb("Lower bound", "-0.99", "loBoundCol"))
                .addColumn(tb("Upper bound", "10", "hiBoundCol"))
                .addColumn(tb("Iterations", "60", "nIterCol")),
            ]

        return Dialog("Finance").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout()
                .addElement(
                    StackLayout(height="100%")
                    .addElement(
                        boxed(
                            TitleElement("Select Finance Function"),
                            SelectBox("")
                            .addOption("Compound Annual Growth Rate (CAGR)", "CAGR")
                            .addOption("Effective Annual Interest Rate (EffectiveRate)", "EffectiveRate")
                            .addOption("Future Value (FV)", "FV")
                            .addOption("Future Value Schedule (FVSchedule)", "FVSchedule")
                            .addOption("Internal Rate of Return (IRR)", "IRR")
                            .addOption("Modified Internal Rate of Return (MIRR)", "MIRR")
                            .addOption("Modified Calendar-Aligned Internal Rate of Return (MXIRR)", "MXIRR")
                            .addOption("Nominal Annual Interest Rate (NominalRate)", "NominalRate")
                            .addOption("Number of Compounding Periods (NPER)", "NPER")
                            .addOption("Net Present Value (NPV)", "NPV")
                            .addOption("Periodic Payment for an Annuity/Loan (PMT)", "PMT")
                            .addOption("Present Value (PV)", "PV")
                            .addOption("Interest Rate per Period for an Annuity (Rate)", "Rate")
                            .addOption("Calendar-Aligned Internal Rate of Return (XIRR)", "XIRR")
                            .addOption("Calendar-Aligned Net Present Value (XNPV)", "XNPV")
                            .bindProperty("functionType"),
                            *[tips(fn) for fn in self.FUNCTION_TIPS],
                        )
                    )
                    .addElement(boxed(tb("Output Column Name", "finance_result", "outputColumn")))
                    .addElement(cond("CAGR",
                        colpick("Beginning Value", "beginValueCol"),
                        colpick("Ending Value", "endValueCol"),
                        colpick("Periods", "periodsCol"),
                    ))
                    .addElement(cond("EffectiveRate",
                        colpick("Nominal Rate", "nominalRateCol"),
                        colpick("Times Compounded per Year", "nperyCol"),
                    ))
                    .addElement(cond("NominalRate",
                        colpick("Effective Rate", "effectRateCol"),
                        colpick("Times Compounded per Year", "nperyCol"),
                    ))
                    .addElement(cond("FV",
                        colpick("Rate", "rateCol"),
                        colpick("Number of Periods", "nperCol"),
                        colpick("Payment", "pmtCol"),
                        colpick("Present Value", "pvCol"),
                        tb("Type (0 = payment at period end, 1 = at start)", "0", "paymentType"),
                    ))
                    .addElement(cond("PV",
                        colpick("Rate", "rateCol"),
                        colpick("Number of Periods", "nperCol"),
                        colpick("Payment", "pmtCol"),
                        colpick("Future Value", "fvCol"),
                        tb("Type (0 = payment at period end, 1 = at start)", "0", "paymentType"),
                    ))
                    .addElement(cond("PMT",
                        colpick("Rate", "rateCol"),
                        colpick("Number of Periods", "nperCol"),
                        colpick("Present Value", "pvCol"),
                        colpick("Future Value", "fvCol"),
                        tb("Type (0 = payment at period end, 1 = at start)", "0", "paymentType"),
                    ))
                    .addElement(cond("NPER",
                        colpick("Rate", "rateCol"),
                        colpick("Payment", "pmtCol"),
                        colpick("Present Value", "pvCol"),
                        colpick("Future Value", "fvCol"),
                        tb("Type (0 = payment at period end, 1 = at start)", "0", "paymentType"),
                    ))
                    .addElement(cond("NPV",
                        colpick("Discount Rate", "rateCol"),
                        colsdd("Cash-flow columns, earliest first", "valueColumns"),
                    ))
                    .addElement(cond("XNPV",
                        colpick("Discount Rate", "rateCol"),
                        colsdd("Cash-flow columns, earliest first", "valueColumns"),
                        colsdd("Date columns, one per cash-flow column in the same order", "dateColumns"),
                    ))
                    .addElement(cond("FVSchedule",
                        colpick("Principal", "principalCol"),
                        colsdd("Rate columns, applied in order", "valueColumns"),
                    ))
                    .addElement(cond("IRR",
                        colsdd("Cash-flow columns, starting with the flow at time zero", "valueColumns"),
                        *solver_fields(),
                    ))
                    .addElement(cond("MIRR",
                        colsdd("Cash-flow columns, starting with the flow at time zero", "valueColumns"),
                        colpick("Finance Rate", "financeRateCol"),
                        colpick("Reinvest Rate", "reinvestRateCol"),
                    ))
                    .addElement(cond("MXIRR",
                        colsdd("Cash-flow columns, earliest first", "valueColumns"),
                        colsdd("Date columns, one per cash-flow column in the same order", "dateColumns"),
                        colpick("Finance Rate", "financeRateCol"),
                        colpick("Reinvest Rate", "reinvestRateCol"),
                    ))
                    .addElement(cond("Rate",
                        colpick("Number of Periods", "nperCol"),
                        colpick("Payment", "pmtCol"),
                        colpick("Present Value", "pvCol"),
                        colpick("Future Value", "fvCol"),
                        tb("Type (0 = payment at period end, 1 = at start)", "0", "paymentType"),
                        *solver_fields(),
                    ))
                    .addElement(cond("XIRR",
                        colsdd("Cash-flow columns, earliest first", "valueColumns"),
                        colsdd("Date columns, one per cash-flow column in the same order", "dateColumns"),
                        *solver_fields(),
                    ))
                )
            )
        )

    # Columns each function must have filled in, keyed by property name -> the
    # label the dialog shows for it, so error messages match what the user sees.
    REQUIRED_FIELDS_BY_FUNCTION = {
        "CAGR": [("beginValueCol", "Beginning Value"), ("endValueCol", "Ending Value"), ("periodsCol", "Periods")],
        "EffectiveRate": [("nominalRateCol", "Nominal Rate"), ("nperyCol", "Times Compounded per Year")],
        "NominalRate": [("effectRateCol", "Effective Rate"), ("nperyCol", "Times Compounded per Year")],
        "FV": [("rateCol", "Rate"), ("nperCol", "Number of Periods"), ("pmtCol", "Payment"), ("pvCol", "Present Value")],
        "PV": [("rateCol", "Rate"), ("nperCol", "Number of Periods"), ("pmtCol", "Payment"), ("fvCol", "Future Value")],
        "PMT": [("rateCol", "Rate"), ("nperCol", "Number of Periods"), ("pvCol", "Present Value"), ("fvCol", "Future Value")],
        "NPER": [("rateCol", "Rate"), ("pmtCol", "Payment"), ("pvCol", "Present Value"), ("fvCol", "Future Value")],
        "NPV": [("rateCol", "Discount Rate")],
        "XNPV": [("rateCol", "Discount Rate")],
        "FVSchedule": [("principalCol", "Principal")],
        "MIRR": [("financeRateCol", "Finance Rate"), ("reinvestRateCol", "Reinvest Rate")],
        "MXIRR": [("financeRateCol", "Finance Rate"), ("reinvestRateCol", "Reinvest Rate")],
        "Rate": [("nperCol", "Number of Periods"), ("pmtCol", "Payment"), ("pvCol", "Present Value"), ("fvCol", "Future Value")],
    }

    # The IRR / XIRR / Rate input checks of finance_solver_inputs in macros/Finance.sql,
    # so that validate() and applyPython() refuse what the macro refuses, with the same
    # messages.
    SOLVER_LABELS = {"irr": "IRR", "xirr": "XIRR", "rate": "Rate"}

    @staticmethod
    def _is_literal_zero(text) -> bool:
        """The macro's rule: drop spaces and parentheses, then a number equal to 0
        (0, 0.0, -0, (0), +.0, 0e0) is zero; anything else, such as a column, is not."""
        s = str(text).replace(" ", "").replace("(", "").replace(")", "")
        try:
            return float(s) == 0
        except ValueError:
            return False

    @staticmethod
    def _literal_n_iter(text):
        """n_iter as the macro's int filter reads a literal: int(), else int(float()),
        so 1500.0 and 1e4 are numbers too. None for a blank or non-numeric value."""
        s = (text or "").strip()
        try:
            return int(s)
        except ValueError:
            try:
                return int(float(s))
            except (ValueError, OverflowError):
                return None

    @classmethod
    def _solver_input_errors(cls, fn, value_columns, pmt, pv, fv, n_iter):
        """(property, message) pairs for the IRR / XIRR / Rate inputs the macro refuses."""
        fn = (fn or "").strip().lower()
        label = cls.SOLVER_LABELS.get(fn)
        if label is None:
            return []
        errors = []
        if fn == "rate":
            entries = [str(v or "").replace(" ", "") for v in (pmt, pv, fv)]
            if all([e == "" or cls._is_literal_zero(e) for e in entries]):
                errors.append(("pmtCol", "Finance Rate: pmt, pv and fv are all blank or zero, "
                                         "so every rate solves it; set at least one of them."))
        else:
            joined = ",".join([str(c) for c in (value_columns or [])])
            entries = [e for e in [c.replace(" ", "") for c in joined.split(",")] if e != ""]
            if not entries:
                errors.append(("valueColumns", f"Finance {label}: select at least one cash-flow "
                                               f"column (value_list); got none."))
            elif all([cls._is_literal_zero(e) for e in entries]):
                errors.append(("valueColumns", f"Finance {label}: every cash-flow entry in value_list "
                                               f"is a literal zero, so there is no rate to solve for."))
        n = cls._literal_n_iter(n_iter)
        if n is not None and n > 1000:
            errors.append(("nIterCol", f"Finance {label}: n_iter must be at most 1000; "
                                       f"got {(n_iter or '').strip()}."))
        return errors

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super().validate(context, component)
        p = component.properties
        ft = p.functionType

        def err(field, msg):
            diagnostics.append(Diagnostic(f"properties.{field}", msg, SeverityLevelEnum.Error))

        if not (p.outputColumn or "").strip():
            err("outputColumn", "Output column name cannot be empty.")

        list_fns = ("NPV", "XNPV", "FVSchedule", "IRR", "MIRR", "MXIRR", "XIRR")
        if ft in list_fns and len(p.valueColumns) == 0:
            err("valueColumns", f"{ft} requires at least one selected column.")

        date_fns = ("XNPV", "XIRR", "MXIRR")
        if ft in date_fns:
            if len(p.dateColumns) == 0:
                err("dateColumns", f"{ft} requires at least one selected date column.")
            elif len(p.valueColumns) != len(p.dateColumns):
                err("dateColumns", "Select the same number of date columns as cash-flow columns.")

        if ft in ("MIRR", "MXIRR") and 0 < len(p.valueColumns) < 2:
            err("valueColumns", f"{ft} needs at least two cash-flow columns.")

        for prop, label in self.REQUIRED_FIELDS_BY_FUNCTION.get(ft, []):
            if not (getattr(p, prop) or "").strip():
                err(prop, f"Select a column for {label}.")

        # What the macro refuses at compile time. A blank value list and blank Rate
        # inputs already have their own messages above.
        for prop, msg in self._solver_input_errors(ft, p.valueColumns, p.pmtCol, p.pvCol,
                                                   p.fvCol, p.nIterCol):
            if prop == "valueColumns" and len(p.valueColumns) == 0:
                continue
            if prop == "pmtCol" and not any([(v or "").strip() for v in (p.pmtCol, p.pvCol, p.fvCol)]):
                continue
            err(prop, msg)

        return diagnostics

    def _extract_schema(self, component: Component) -> str:
        try:
            raw = component.ports.inputs[0].schema
            schema = json.loads(raw) if isinstance(raw, str) else (raw or {})
            fields_array = [
                {"name": f["name"], "dataType": f["dataType"]["type"]}
                for f in schema.get("fields", [])
            ]
            return json.dumps(fields_array)
        except Exception:
            return ""

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        relation_name = self.get_relation_names(newState, context)
        schema = self._extract_schema(newState)
        newProperties = dataclasses.replace(
            newState.properties,
            relation_name=relation_name,
            schema=schema,
        )
        return self._with_port_hints(newState.bindProperties(newProperties))

    def _with_port_hints(self, component: Component) -> Component:
        # Tell the UI what the output port holds, its icon and the inputs it comes from
        # Hints are display only: on a CBP without these fields or icons, keep the component as it is
        try:
            props = component.properties
            description = f"{props.functionType} result in {props.outputColumn}"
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

    def apply(self, props: FinanceProperties) -> str:
        # Generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        def quote(s):
            return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

        def q(val):
            # Numeric inputs: blank becomes a neutral 0 so the SQL stays valid.
            return quote("0" if (val is None or str(val).strip() == "") else str(val).strip())

        def qraw(val):
            # Blank is passed through so the macro applies its own default.
            return quote("" if val is None else str(val).strip())

        value_list = ",".join(props.valueColumns) if props.valueColumns else ""
        date_list = ",".join(props.dateColumns) if props.dateColumns else ""

        arguments = [
            str(props.relation_name),                                                        # relation_name
            q(props.functionType),                                                           # function_type
            q(props.outputColumn if props.outputColumn.strip() != "" else "finance_result"), # output_column
            qraw(props.rateCol),                                                             # rate
            qraw(props.nperCol),                                                             # nper
            qraw(props.pmtCol),                                                              # pmt
            qraw(props.pvCol),                                                               # pv
            qraw(props.fvCol),                                                               # fv
            q(props.paymentType),                                                            # pay_type
            qraw(props.principalCol),                                                        # principal
            qraw(value_list),                                                                # value_list
            qraw(date_list),                                                                 # date_list
            qraw(props.beginValueCol),                                                       # begin_value
            qraw(props.endValueCol),                                                         # end_value
            qraw(props.periodsCol),                                                          # periods
            qraw(props.nominalRateCol),                                                      # nominal_rate
            qraw(props.effectRateCol),                                                       # effect_rate
            qraw(props.nperyCol),                                                            # npery
            qraw(props.financeRateCol),                                                      # finance_rate
            qraw(props.reinvestRateCol),                                                     # reinvest_rate
            qraw(props.loBoundCol),                                                          # lo_bound
            qraw(props.hiBoundCol),                                                          # hi_bound
            qraw(props.nIterCol),                                                            # n_iter
        ]

        params = ",".join(arguments)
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

        def param(macro_name, property_name):
            # Macro params are snake_case (rate, value_list, ...); unloadProperties writes the property names
            return parametersMap.get(macro_name) or parametersMap.get(property_name)

        def column_list(macro_name, property_name):
            # apply() joins the columns into one comma-separated string
            raw = parametersMap.get(macro_name)
            if raw is None:
                return _parse_py_literal(parametersMap.get(property_name), [])
            return [c.strip() for c in raw.lstrip("'").rstrip("'").split(",") if c.strip()]

        def clean(v, default="0"):
            if v is None or str(v).strip() == "" or str(v).strip() == "''":
                return default
            return str(v).lstrip("'").rstrip("'")

        def cleancol(v):
            if v is None:
                return ""
            return str(v).lstrip("'").rstrip("'")

        return Finance.FinanceProperties(
            relation_name=_parse_py_literal(parametersMap.get('relation_name'), []),
            schema=parametersMap.get('schema', ''),
            functionType=clean(param('function_type', 'functionType'), 'FV'),
            outputColumn=clean(param('output_column', 'outputColumn'), 'finance_result'),
            rateCol=cleancol(param('rate', 'rateCol')),
            nperCol=cleancol(param('nper', 'nperCol')),
            pmtCol=cleancol(param('pmt', 'pmtCol')),
            pvCol=cleancol(param('pv', 'pvCol')),
            fvCol=cleancol(param('fv', 'fvCol')),
            principalCol=cleancol(param('principal', 'principalCol')),
            beginValueCol=cleancol(param('begin_value', 'beginValueCol')),
            endValueCol=cleancol(param('end_value', 'endValueCol')),
            periodsCol=cleancol(param('periods', 'periodsCol')),
            nominalRateCol=cleancol(param('nominal_rate', 'nominalRateCol')),
            effectRateCol=cleancol(param('effect_rate', 'effectRateCol')),
            nperyCol=cleancol(param('npery', 'nperyCol')),
            financeRateCol=cleancol(param('finance_rate', 'financeRateCol')),
            reinvestRateCol=cleancol(param('reinvest_rate', 'reinvestRateCol')),
            loBoundCol=cleancol(param('lo_bound', 'loBoundCol')),
            hiBoundCol=cleancol(param('hi_bound', 'hiBoundCol')),
            nIterCol=cleancol(param('n_iter', 'nIterCol')),
            valueColumns=column_list('value_list', 'valueColumns'),
            dateColumns=column_list('date_list', 'dateColumns'),
            paymentType=clean(param('pay_type', 'paymentType'), '0'),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # Convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("functionType", str(properties.functionType)),
                MacroParameter("outputColumn", str(properties.outputColumn)),
                MacroParameter("rateCol", str(properties.rateCol)),
                MacroParameter("nperCol", str(properties.nperCol)),
                MacroParameter("pmtCol", str(properties.pmtCol)),
                MacroParameter("pvCol", str(properties.pvCol)),
                MacroParameter("fvCol", str(properties.fvCol)),
                MacroParameter("principalCol", str(properties.principalCol)),
                MacroParameter("beginValueCol", str(properties.beginValueCol)),
                MacroParameter("endValueCol", str(properties.endValueCol)),
                MacroParameter("periodsCol", str(properties.periodsCol)),
                MacroParameter("nominalRateCol", str(properties.nominalRateCol)),
                MacroParameter("effectRateCol", str(properties.effectRateCol)),
                MacroParameter("nperyCol", str(properties.nperyCol)),
                MacroParameter("financeRateCol", str(properties.financeRateCol)),
                MacroParameter("reinvestRateCol", str(properties.reinvestRateCol)),
                MacroParameter("loBoundCol", str(properties.loBoundCol)),
                MacroParameter("hiBoundCol", str(properties.hiBoundCol)),
                MacroParameter("nIterCol", str(properties.nIterCol)),
                MacroParameter("valueColumns", json.dumps(properties.valueColumns)),
                MacroParameter("dateColumns", json.dumps(properties.dateColumns)),
                MacroParameter("paymentType", str(properties.paymentType)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        relation_name = self.get_relation_names(component, context)
        schema = self._extract_schema(component)
        newProperties = dataclasses.replace(
            component.properties,
            relation_name=relation_name,
            schema=schema,
        )
        return self._with_port_hints(component.bindProperties(newProperties))

    def applyPython(self, spark: SparkSession, in0: DataFrame) -> DataFrame:
        from pyspark.sql import functions as F
        
        props = self.props
        fn = (props.functionType or "FV").strip().lower()
        out_col = (props.outputColumn or "").strip() or "finance_result"

        rate = F.expr((props.rateCol or "").strip() or "0").cast("double")
        nper = F.expr((props.nperCol or "").strip() or "0").cast("double")
        pmt = F.expr((props.pmtCol or "").strip() or "0").cast("double")
        pv = F.expr((props.pvCol or "").strip() or "0").cast("double")
        fv = F.expr((props.fvCol or "").strip() or "0").cast("double")
        pay_type = F.expr((props.paymentType or "").strip() or "0").cast("double")
        principal = F.expr((props.principalCol or "").strip() or "0").cast("double")
        begin_value = F.expr((props.beginValueCol or "").strip() or "0").cast("double")
        end_value = F.expr((props.endValueCol or "").strip() or "0").cast("double")
        periods = F.expr((props.periodsCol or "").strip() or "1").cast("double")
        nominal_rate = F.expr((props.nominalRateCol or "").strip() or "0").cast("double")
        effect_rate = F.expr((props.effectRateCol or "").strip() or "0").cast("double")
        npery = F.expr((props.nperyCol or "").strip() or "1").cast("double")
        finance_rate = F.expr((props.financeRateCol or "").strip() or "0").cast("double")
        reinvest_rate = F.expr((props.reinvestRateCol or "").strip() or "0").cast("double")

        value_text = [str(c).strip() for c in (props.valueColumns or []) if str(c).strip()]
        date_text = [str(c).strip() for c in (props.dateColumns or []) if str(c).strip()]
        values = [F.expr(c).cast("double") for c in value_text]
        first_date = date_text[0] if date_text else "0"
        # Whole days as a double, so that days / 365.0 is a full-precision fraction
        # (an integer over a decimal literal would be a decimal rounded to 6 places).
        gap_text = [f"cast(datediff(cast({d} as date), cast({first_date} as date)) as double)"
                    for d in date_text]
        gaps = [F.expr(g).cast("double") for g in gap_text]

        zero = F.lit(0.0)
        null = F.lit(None).cast("double")

        lo_text = "cast(" + ((props.loBoundCol or "").strip() or "-0.99") + " as double)"
        hi_text = "cast(" + ((props.hiBoundCol or "").strip() or "10") + " as double)"
        n_text = (props.nIterCol or "").strip() or "60"
        # Same checks as the macro: nothing to solve, or a literal n_iter above 1000,
        # is an error. Blank or <= 0 means 60 rounds.
        errors = self._solver_input_errors(fn, props.valueColumns, props.pmtCol, props.pvCol,
                                           props.fvCol, props.nIterCol)
        if errors:
            raise ValueError(errors[0][1])
        n_literal = self._literal_n_iter(n_text)
        if n_literal is not None:
            rounds_text = str(n_literal if n_literal > 0 else 60)
        else:
            rounds_text = f"if(cast({n_text} as int) > 0, cast({n_text} as int), 60)"
        # Lambda variables carry the _fin_ prefix so a source column named acc or i
        # cannot shadow them.
        mid_text = "((_fin_acc.lo + _fin_acc.hi) / 2.0)"
        bisect_text = "".join([
            "aggregate(sequence(1, {rounds}),",
            " named_struct('lo', {lo}, 'hi', {hi}, 'flo', {f_lo}),",
            " (_fin_acc, _fin_i) -> named_struct(",
            "'lo', if(sign({f_mid}) = sign(_fin_acc.flo), {mid}, _fin_acc.lo),",
            " 'hi', if(sign({f_mid}) = sign(_fin_acc.flo), _fin_acc.hi, {mid}),",
            " 'flo', if(sign({f_mid}) = sign(_fin_acc.flo), {f_mid}, _fin_acc.flo)),",
            " _fin_acc -> (_fin_acc.lo + _fin_acc.hi) / 2.0)",
        ])

        if fn == "cagr":
            result = F.pow(end_value / F.when(begin_value == 0, null).otherwise(begin_value),
                           F.lit(1.0) / periods) - 1

        elif fn == "effectiverate":
            result = F.pow(1 + nominal_rate / F.when(npery == 0, null).otherwise(npery),
                           npery) - 1

        elif fn == "nominalrate":
            result = npery * (F.pow(1 + effect_rate,
                                    F.lit(1.0) / F.when(npery == 0, null).otherwise(npery)) - 1)

        elif fn == "fv":
            growth = F.pow(1 + rate, nper)
            result = F.when(rate == 0, zero - (pv + pmt * nper)).otherwise(
                zero - (pv * growth + pmt * (1 + rate * pay_type) * (growth - 1) / rate))

        elif fn == "pv":
            growth = F.pow(1 + rate, nper)
            result = F.when(rate == 0, zero - (fv + pmt * nper)).otherwise(
                (zero - (fv + pmt * (1 + rate * pay_type) * (growth - 1) / rate)) / growth)

        elif fn == "pmt":
            growth = F.pow(1 + rate, nper)
            result = F.when(rate == 0,
                            (zero - (pv + fv))
                            / F.when(nper == 0, null).otherwise(nper)).otherwise(
                (zero - (pv * growth + fv)) / ((1 + rate * pay_type) * (growth - 1) / rate))

        elif fn == "nper":
            due = pmt * (1 + rate * pay_type)
            base = due + pv * rate
            result = F.when(rate == 0,
                            (zero - (pv + fv))
                            / F.when(pmt == 0, null).otherwise(pmt)).otherwise(
                F.log((due - fv * rate) / F.when(base == 0, null).otherwise(base))
                / F.log(1 + rate))

        elif fn == "npv":
            result = sum([v / F.pow(1 + rate, F.lit(float(i + 1)))
                          for i, v in enumerate(values)], zero)

        elif fn == "xnpv":
            result = sum([v / F.pow(1 + rate, gaps[i] / 365.0)
                          for i, v in enumerate(values)], zero)

        elif fn == "fvschedule":
            result = principal
            for schedule_rate in values:
                result = result * (1 + schedule_rate)

        elif fn == "mirr":
            gains = sum([F.when(v > 0,
                                v * F.pow(1 + reinvest_rate,
                                          F.lit(float(len(values) - 1 - i))))
                         .otherwise(zero) for i, v in enumerate(values)], zero)
            costs = sum([F.when(v < 0, v / F.pow(1 + finance_rate, F.lit(float(i))))
                         .otherwise(zero) for i, v in enumerate(values)], zero)
            result = F.pow((zero - gains) / F.when(costs == 0, null).otherwise(costs),
                           F.lit(1.0 / (len(values) - 1))) - 1

        elif fn == "mxirr":
            span = gaps[len(values) - 1]
            gains = sum([F.when(v > 0, v * F.pow(1 + reinvest_rate, (span - gaps[i]) / 365.0))
                         .otherwise(zero) for i, v in enumerate(values)], zero)
            costs = sum([F.when(v < 0, v / F.pow(1 + finance_rate, gaps[i] / 365.0))
                         .otherwise(zero) for i, v in enumerate(values)], zero)
            result = F.pow((zero - gains) / F.when(costs == 0, null).otherwise(costs),
                           F.lit(365.0) / F.when(span == 0, null).otherwise(span)) - 1

        elif fn == "irr":
            f_lo = " + ".join([f"({c}) / power(1 + ({lo_text}), {i})"
                               for i, c in enumerate(value_text)] or ["0"])
            f_mid = " + ".join([f"({c}) / power(1 + {mid_text}, {i})"
                                for i, c in enumerate(value_text)] or ["0"])
            solved = F.expr(bisect_text.format(rounds=rounds_text, lo=lo_text, hi=hi_text,
                                               mid=mid_text, f_lo=f_lo, f_mid=f_mid))
            result = F.when(sum(values, zero).isNull(), null).otherwise(solved)

        elif fn == "xirr":
            offsets = gap_text + ["0"] * (len(value_text) - len(gap_text))
            f_lo = " + ".join([f"({c}) / power(1 + ({lo_text}), ({g}) / 365.0)"
                               for c, g in zip(value_text, offsets)] or ["0"])
            f_mid = " + ".join([f"({c}) / power(1 + {mid_text}, ({g}) / 365.0)"
                                for c, g in zip(value_text, offsets)] or ["0"])
            solved = F.expr(bisect_text.format(rounds=rounds_text, lo=lo_text, hi=hi_text,
                                               mid=mid_text, f_lo=f_lo, f_mid=f_mid))
            result = F.when(sum(values, zero).isNull(), null).otherwise(solved)

        elif fn == "rate":
            nper_text = (props.nperCol or "").strip() or "0"
            pmt_text = (props.pmtCol or "").strip() or "0"
            pv_text = (props.pvCol or "").strip() or "0"
            fv_text = (props.fvCol or "").strip() or "0"
            type_text = (props.paymentType or "").strip() or "0"
            f_lo = (f"case when ({lo_text}) = 0"
                    + f" then ({pv_text}) + ({pmt_text}) * ({nper_text}) + ({fv_text})"
                    + f" else ({pv_text}) * power(1 + ({lo_text}), ({nper_text}))"
                    + f" + ({pmt_text}) * (1 + ({lo_text}) * ({type_text}))"
                    + f" * (power(1 + ({lo_text}), ({nper_text})) - 1) / ({lo_text})"
                    + f" + ({fv_text}) end")
            f_mid = (f"case when {mid_text} = 0"
                     + f" then ({pv_text}) + ({pmt_text}) * ({nper_text}) + ({fv_text})"
                     + f" else ({pv_text}) * power(1 + {mid_text}, ({nper_text}))"
                     + f" + ({pmt_text}) * (1 + {mid_text} * ({type_text}))"
                     + f" * (power(1 + {mid_text}, ({nper_text})) - 1) / {mid_text}"
                     + f" + ({fv_text}) end")
            solved = F.expr(bisect_text.format(rounds=rounds_text, lo=lo_text, hi=hi_text,
                                               mid=mid_text, f_lo=f_lo, f_mid=f_mid))
            result = F.when((nper + pmt + pv + fv + pay_type).isNull(), null).otherwise(solved)

        else:
            result = F.lit(None).cast("double")

        return in0.withColumn(out_col, result.cast("double"))
