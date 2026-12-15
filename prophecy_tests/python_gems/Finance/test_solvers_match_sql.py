"""The gem's solvers and the SQL macro must agree to the last digit.

Both run the same fixed-round bisection, so being merely close is not good enough.
The constants below were produced by running macros/Finance.sql on DuckDB. If this
file starts failing, applyPython and the macro have drifted apart.
"""

import datetime as dt
import pytest

IRR_FROM_SQL = 0.23375192852825866
XIRR_FROM_SQL = 0.09999999999999998
RATE_FROM_SQL = 0.05000067582742894
# Gaps of 105 and 406 days, which 365 does not divide: the day fraction has to be a
# full double on both sides, not a decimal rounded to six places.
XIRR_UNEVEN_FROM_SQL = 0.11438711927555156

FLOWS = {"out": -1000.0, "f1": 500.0, "f2": 500.0, "f3": 500.0}


def test_irr_matches_the_macro_exactly(one_row):
    got = one_row(FLOWS, functionType="IRR",
                  valueColumns=["out", "f1", "f2", "f3"], nIterCol="60")
    assert got == IRR_FROM_SQL


def test_xirr_matches_the_macro_exactly(one_row):
    got = one_row({"out": -1000.0, "cash": 1100.0,
                   "d0": dt.date(2024, 1, 1), "d1": dt.date(2024, 12, 31)},
                  functionType="XIRR", valueColumns=["out", "cash"],
                  dateColumns=["d0", "d1"], nIterCol="60")
    assert got == XIRR_FROM_SQL


def test_xirr_with_uneven_gaps_matches_the_macro_exactly(one_row):
    got = one_row({"out": -1000.0, "c1": 300.0, "c2": 800.0,
                   "d0": dt.date(2024, 1, 1), "d1": dt.date(2024, 4, 15), "d2": dt.date(2025, 2, 10)},
                  functionType="XIRR", valueColumns=["out", "c1", "c2"],
                  dateColumns=["d0", "d1", "d2"], nIterCol="60")
    assert got == XIRR_UNEVEN_FROM_SQL


def test_rate_matches_the_macro_exactly(one_row):
    got = one_row({"nper": 10.0, "pmt": -1295.05, "pv": 10000.0, "fv": 0.0},
                  functionType="Rate",
                  nperCol="nper", pmtCol="pmt", pvCol="pv", fvCol="fv", nIterCol="60")
    assert got == RATE_FROM_SQL


@pytest.mark.parametrize("iterations", ["", "0", "-5"])
def test_a_missing_iteration_count_means_sixty(one_row, iterations):
    """The macro falls back to 60 rounds, so the gem has to make the same choice."""
    got = one_row(FLOWS, functionType="IRR",
                  valueColumns=["out", "f1", "f2", "f3"], nIterCol=iterations)
    assert got == IRR_FROM_SQL


def test_default_bracket_matches_the_macro(one_row):
    """Blank bounds mean -0.99 and 10 on both sides."""
    blank = one_row(FLOWS, functionType="IRR", valueColumns=["out", "f1", "f2", "f3"])
    spelled_out = one_row(FLOWS, functionType="IRR",
                          valueColumns=["out", "f1", "f2", "f3"],
                          loBoundCol="-0.99", hiBoundCol="10")
    assert blank == spelled_out == IRR_FROM_SQL


def test_an_unsupported_function_yields_null(one_row):
    """The macro emits NULL for a function it does not know; the gem must agree."""
    assert one_row({"a": 1.0}, functionType="NotAFunction") is None


def test_the_output_column_is_appended_without_dropping_inputs(spark, create_gem):
    """The macro does SELECT *, <expr>, so every input column has to survive."""
    from pyspark.sql import Row
    df = spark.createDataFrame([Row(rate=0.05, nper=10.0, pmt=-100.0, pv=-1000.0)])
    gem = create_gem(functionType="FV", outputColumn="my_result",
                     rateCol="rate", nperCol="nper", pmtCol="pmt", pvCol="pv")
    out = gem.applyPython(spark, df)
    assert out.columns == ["rate", "nper", "pmt", "pv", "my_result"]


def test_a_thousand_rounds_is_the_most_allowed(one_row):
    got = one_row(FLOWS, functionType="IRR",
                  valueColumns=["out", "f1", "f2", "f3"], nIterCol="1000")
    assert got == pytest.approx(IRR_FROM_SQL, abs=1e-12)


@pytest.mark.parametrize("fn, label", [("IRR", "IRR"), ("XIRR", "XIRR"), ("Rate", "Rate")])
def test_more_than_a_thousand_rounds_is_refused_like_the_macro(spark, create_gem, fn, label):
    """The macro refuses n_iter above 1000 at compile time; a literal is refused up front here."""
    from pyspark.sql import Row
    gem = create_gem(functionType=fn, outputColumn="finance_result",
                     valueColumns=["out", "f1"], dateColumns=["d0", "d1"],
                     nperCol="n", pmtCol="p", pvCol="v", nIterCol="1001")
    df = spark.createDataFrame([Row(out=-1.0, f1=2.0, d0=dt.date(2024, 1, 1), d1=dt.date(2025, 1, 1),
                                    n=1.0, p=1.0, v=1.0)])
    with pytest.raises(ValueError, match=f"Finance {label}: n_iter must be between 1 and 1000; got 1001"):
        gem.applyPython(spark, df)


def test_more_than_a_thousand_rounds_from_a_column_fails_the_row(spark, create_gem):
    """A column-valued n_iter is only known per row, so the check runs there."""
    from pyspark.sql import Row
    gem = create_gem(functionType="IRR", outputColumn="finance_result",
                     valueColumns=["out", "f1", "f2", "f3"], nIterCol="rounds")
    df = spark.createDataFrame([Row(rounds=5000, **FLOWS)])
    with pytest.raises(Exception, match="n_iter must be between 1 and 1000; got 5000"):
        gem.applyPython(spark, df).collect()


def test_a_column_named_like_the_fold_state_does_not_shadow_it(one_row):
    """Source columns acc and i used to shadow the fold's lambda variables."""
    got = one_row({"acc": -1000.0, "i": 500.0, "lo": 500.0, "hi": 500.0, "flo": 0.0},
                  functionType="IRR", valueColumns=["acc", "i", "lo", "hi"], nIterCol="60")
    assert got == IRR_FROM_SQL


def test_a_null_cash_flow_yields_null_like_the_macro(many_rows):
    got = many_rows(
        [{"out": -1000.0, "cash": 1100.0, "d0": dt.date(2024, 1, 1), "d1": dt.date(2024, 12, 31)},
         {"out": -1000.0, "cash": None, "d0": dt.date(2024, 1, 1), "d1": dt.date(2024, 12, 31)}],
        functionType="XIRR", valueColumns=["out", "cash"], dateColumns=["d0", "d1"], nIterCol="60")
    assert got == [XIRR_FROM_SQL, None]


@pytest.mark.parametrize("missing", ["nper", "pmt", "pv", "fv"])
def test_a_null_rate_input_yields_null_like_the_macro(many_rows, missing):
    row = {"nper": 10.0, "pmt": -1295.05, "pv": 10000.0, "fv": 0.0}
    got = many_rows([row, {**row, missing: None}], functionType="Rate",
                    nperCol="nper", pmtCol="pmt", pvCol="pv", fvCol="fv", nIterCol="60")
    assert got == [RATE_FROM_SQL, None]
