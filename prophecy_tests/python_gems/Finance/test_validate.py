"""The gem's validate() flags the IRR, XIRR and Rate inputs the SQL macro refuses at
compile time, with the macro's messages, so the dialog shows them before a run."""

import pytest

IRR = dict(functionType="IRR", valueColumns=["out", "f1"], nIterCol="60")
XIRR = dict(functionType="XIRR", valueColumns=["out", "f1"], dateColumns=["d0", "d1"], nIterCol="60")
RATE = dict(functionType="Rate", nperCol="n", pmtCol="p", pvCol="v", fvCol="f", nIterCol="60")


@pytest.mark.parametrize("props", [IRR, XIRR, RATE], ids=["IRR", "XIRR", "Rate"])
def test_valid_solver_inputs_have_no_diagnostics(validate, props):
    assert validate(**props) == []


@pytest.mark.parametrize("fn, props", [("IRR", IRR), ("XIRR", XIRR)])
@pytest.mark.parametrize("zeros", [["0", "0"], [" (0) ", "-0.0"], ["+.0", "0e0"]])
def test_cash_flows_that_are_all_literal_zero_are_flagged(validate, fn, props, zeros):
    assert validate(**{**props, "valueColumns": zeros}) == [
        ("properties.valueColumns",
         f"Finance {fn}: every cash-flow entry in value_list is a literal zero, so there is no rate to solve for.")]


def test_a_literal_zero_next_to_a_column_is_not_flagged(validate):
    assert validate(**{**IRR, "valueColumns": ["0", "out"]}) == []


def test_a_blank_value_list_keeps_its_own_message(validate):
    assert validate(**{**IRR, "valueColumns": []}) == [
        ("properties.valueColumns", "IRR requires at least one selected column.")]


@pytest.mark.parametrize("pmt, pv, fv", [("0", "0", "0"), ("-0", "(0.0)", "0e0")])
def test_rate_with_nothing_to_solve_is_flagged(validate, pmt, pv, fv):
    assert validate(**{**RATE, "pmtCol": pmt, "pvCol": pv, "fvCol": fv}) == [
        ("properties.pmtCol",
         "Finance Rate: pmt, pv and fv are all blank or zero, so every rate solves it; set at least one of them.")]


def test_rate_with_one_non_zero_input_is_not_flagged(validate):
    assert validate(**{**RATE, "pmtCol": "0", "fvCol": "0"}) == []


@pytest.mark.parametrize("props", [IRR, XIRR, RATE], ids=["IRR", "XIRR", "Rate"])
@pytest.mark.parametrize("n_iter", ["1001", "1500.0", "1e4"])
def test_more_than_a_thousand_rounds_is_flagged(validate, props, n_iter):
    fn = props["functionType"]
    assert validate(**{**props, "nIterCol": n_iter}) == [
        ("properties.nIterCol", f"Finance {fn}: n_iter must be at most 1000; got {n_iter}.")]


@pytest.mark.parametrize("n_iter", ["1000", "", "0", "-5", "rounds_col"])
def test_n_iter_up_to_a_thousand_or_a_column_is_not_flagged(validate, n_iter):
    assert validate(**{**IRR, "nIterCol": n_iter}) == []


def test_other_functions_ignore_the_solver_fields(validate):
    assert validate(functionType="NPV", rateCol="r", valueColumns=["0"], nIterCol="5000") == []
