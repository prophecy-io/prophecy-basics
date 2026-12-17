"""Finance: validate rejects values the macro would turn into wrong numbers or broken SQL."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

INPUT_COLUMNS = ["rate", "nper", "pmt", "pv", "fv", "cf0", "cf1", "cf2", "d0", "d1"]
FV_CONFIG = dict(functionType="FV", rateCol="rate", nperCol="nper", pmtCol="pmt", pvCol="pv")
IRR_CONFIG = dict(functionType="IRR", valueColumns=["cf0", "cf1", "cf2"])
XIRR_CONFIG = dict(functionType="XIRR", valueColumns=["cf0", "cf1"], dateColumns=["d0", "d1"])
RATE_CONFIG = dict(functionType="Rate", nperCol="nper", pmtCol="pmt", pvCol="pv", fvCol="fv")


@pytest.fixture
def diagnostics(project):
    gem = project.gems[("prophecy_basics", "Finance")].instance
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[SimpleNamespace(name="Finance")], projectName="prophecy_basics")

    def run(columns=INPUT_COLUMNS, relation_name=("src",), **config):
        props = gem.FinanceProperties(relation_name=list(relation_name), **config)
        fields = [{"name": name, "dataType": {"type": "Double"}} for name in columns]
        port = SimpleNamespace(schema=json.dumps({"fields": fields}))
        component = SimpleNamespace(properties=props, ports=SimpleNamespace(inputs=[port]))
        return gem.validate(context, component)

    return run


@pytest.fixture
def messages(diagnostics):
    return lambda **kwargs: [d.message for d in diagnostics(**kwargs)]


@pytest.mark.parametrize("config", [
    FV_CONFIG,
    IRR_CONFIG,
    XIRR_CONFIG,
    RATE_CONFIG,
    {**FV_CONFIG, "rateCol": "rate / 12", "paymentType": "1"},
    {**IRR_CONFIG, "loBoundCol": "-0.5", "hiBoundCol": "2", "nIterCol": "200"},
], ids=["fv", "irr", "xirr", "rate", "expression_input", "solver_settings"])
def test_valid_configuration_has_no_errors(messages, config):
    assert messages(**config) == []


@pytest.mark.parametrize("function", ["FV", "PV", "PMT", "NPER", "Rate"])
def test_type_must_be_0_or_1(messages, function):
    config = {**FV_CONFIG, **RATE_CONFIG, "functionType": function}
    assert messages(**config, paymentType="0") == []
    assert messages(**config, paymentType="1") == []
    assert messages(**config, paymentType="") == []
    assert "Type must be 0 or 1." in messages(**config, paymentType="2")


def test_type_is_not_checked_for_a_function_without_it(messages):
    assert messages(**IRR_CONFIG, paymentType="2") == []


@pytest.mark.parametrize("function_config", [IRR_CONFIG, XIRR_CONFIG, RATE_CONFIG])
def test_bounds_must_be_numbers(messages, function_config):
    assert "Lower bound must be a number." in messages(**function_config, loBoundCol="low")
    assert "Upper bound must be a number." in messages(**function_config, hiBoundCol="1; drop")


def test_lower_bound_must_be_greater_than_minus_one(messages):
    assert "Lower bound must be greater than -1." in messages(**IRR_CONFIG, loBoundCol="-1")
    assert messages(**IRR_CONFIG, loBoundCol="-0.99") == []


def test_lower_bound_must_be_less_than_upper_bound(messages):
    assert "Lower bound must be less than Upper bound." in messages(**IRR_CONFIG, loBoundCol="2", hiBoundCol="2")
    assert messages(**IRR_CONFIG, loBoundCol="0", hiBoundCol="5") == []


def test_bounds_are_not_checked_for_a_function_without_them(messages):
    assert messages(**FV_CONFIG, loBoundCol="low") == []


@pytest.mark.parametrize("iterations", ["1e3", "k", "2.5", "0", "201", "-3"])
def test_iterations_must_be_a_whole_number_between_1_and_200(messages, iterations):
    assert "Iterations must be a whole number between 1 and 200." in messages(**IRR_CONFIG, nIterCol=iterations)


@pytest.mark.parametrize("iterations", ["", "1", "60", "200"])
def test_valid_or_blank_iterations_are_accepted(messages, iterations):
    assert messages(**IRR_CONFIG, nIterCol=iterations) == []


@pytest.mark.parametrize("function_config", [IRR_CONFIG, XIRR_CONFIG])
def test_irr_and_xirr_need_two_cash_flow_columns(messages, function_config):
    config = {**function_config, "valueColumns": ["cf0"], "dateColumns": ["d0"]}
    assert f"Select at least two Cash-flow columns for {function_config['functionType']}." in messages(**config)


def test_output_name_must_not_match_an_input_column(messages):
    assert "Output Column Name must be different from the input columns: rate." in messages(
        **FV_CONFIG, outputColumn="RATE")
    assert messages(**FV_CONFIG, outputColumn="fv_out") == []


def test_output_name_check_is_skipped_without_a_schema(messages):
    assert messages(columns=[], **FV_CONFIG, outputColumn="rate") == []


def test_selected_columns_must_exist_in_the_input(messages):
    config = {**FV_CONFIG, "rateCol": "rte", "pmtCol": "PMT"}
    assert "Columns not found in the input: rte." in messages(**config)


def test_missing_column_is_a_warning_not_an_error(diagnostics):
    found = diagnostics(**{**FV_CONFIG, "rateCol": "rte"})
    assert [(d.message, d.severity.name) for d in found] == [("Columns not found in the input: rte.", "Warning")]


def test_output_name_clash_stays_an_error(diagnostics):
    found = diagnostics(**FV_CONFIG, outputColumn="rate")
    assert [d.severity.name for d in found] == ["Error"]


@pytest.mark.parametrize("word", ["null", "NULL", "true", "False", "current_date", "Current_Timestamp"])
def test_sql_keywords_are_not_checked_against_the_schema(messages, word):
    assert messages(**{**FV_CONFIG, "rateCol": word}) == []


def test_missing_cash_flow_and_date_columns_are_reported(messages):
    config = {**XIRR_CONFIG, "valueColumns": ["cf0", "gone"], "dateColumns": ["d0", "d_gone"]}
    assert "Columns not found in the input: gone, d_gone." in messages(**config)


def test_column_existence_is_skipped_without_a_schema(messages):
    assert messages(columns=[], **{**FV_CONFIG, "rateCol": "rte"}) == []


def test_expressions_are_not_checked_against_the_schema(messages):
    assert messages(**{**FV_CONFIG, "rateCol": "annual_rate / 12"}) == []


def test_missing_input_is_reported(messages):
    assert "Connect an input to the Finance gem." in messages(relation_name=[""], **FV_CONFIG)


def test_unknown_function_is_reported(messages):
    assert "Select a valid Finance function." in messages(functionType="Bogus")


def test_messages_use_the_dialog_labels(messages):
    assert "Select at least one Cash-flow column for NPV." in messages(functionType="NPV", rateCol="rate")
    assert "Select at least one Date column for XNPV." in messages(
        functionType="XNPV", rateCol="rate", valueColumns=["cf0"])
    assert "Select the same number of Date columns as Cash-flow columns." in messages(
        functionType="XIRR", valueColumns=["cf0", "cf1"], dateColumns=["d0"])
