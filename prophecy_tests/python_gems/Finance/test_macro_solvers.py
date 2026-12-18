"""Compile-time behaviour of the SQL macro's solvers (IRR, XIRR, Rate).

The solvers render one fold expression rather than a chain of CTEs per round, and refuse
inputs that leave nothing to solve. The results themselves are checked by the dbt tests
(test_iterative_solvers.sql). These tests render macros/Finance.sql with plain jinja2,
stubbing the dbt helpers it uses.
"""

import os

import jinja2
import jinja2.runtime
import pytest

MACRO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "macros", "Finance.sql")
ARGS = ["relation_name", "function_type", "output_column", "rate", "nper", "pmt", "pv", "fv",
        "pay_type", "principal", "value_list", "date_list", "begin_value", "end_value", "periods",
        "nominal_rate", "effect_rate", "npery", "finance_rate", "reinvest_rate", "lo_bound",
        "hi_bound", "n_iter"]
FOLD_DIALECTS = ["duckdb", "default", "snowflake"]
ALL_DIALECTS = FOLD_DIALECTS + ["bigquery"]


class CompilerError(Exception):
    pass


class _Returned(Exception):
    def __init__(self, value):
        super().__init__()
        self.value = value


def _return(value):
    raise _Returned(value)


class _Exceptions:
    @staticmethod
    def raise_compiler_error(msg):
        raise CompilerError(msg)


class _DbtContext(jinja2.runtime.Context):
    """Like dbt, a macro's return(...) becomes the value of the call that invoked it."""

    def call(__self, __obj, *args, **kwargs):
        try:
            return super().call(__obj, *args, **kwargs)
        except _Returned as r:
            if isinstance(__obj, jinja2.runtime.Macro):
                return r.value
            raise


class _Package:
    """Stands in for the prophecy_basics namespace: prophecy_basics.<macro> in the same file."""

    module = None

    def __getattr__(self, name):
        return getattr(self.module, name)


def render(dialect, **kwargs):
    """Render <dialect>__Finance the way dbt would, and hand back the SQL."""
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    env.context_class = _DbtContext
    package = _Package()
    helpers = {"return": _return, "exceptions": _Exceptions, "prophecy_basics": package}
    with open(MACRO) as f:
        package.module = env.from_string(f.read()).make_module(helpers)
    macro = getattr(package.module, f"{dialect}__Finance")
    kwargs.setdefault("relation_name", ["src"])
    kwargs.setdefault("output_column", "finance_result")
    kwargs.setdefault("pay_type", "0")
    try:
        return str(macro(*[kwargs.get(a, "") for a in ARGS]))
    except _Returned as r:
        return str(r.value)


IRR_CALL = dict(function_type="IRR", value_list="out,f1,f2,f3", n_iter="60")
XIRR_CALL = dict(function_type="XIRR", value_list="out,cash", date_list="d0,d1", n_iter="60")
RATE_CALL = dict(function_type="Rate", nper="nper", pmt="pmt", pv="pv", fv="fv", n_iter="60")


# ---------------------------------------------------------------- shape


@pytest.mark.parametrize("dialect", FOLD_DIALECTS)
@pytest.mark.parametrize("call", [IRR_CALL, XIRR_CALL, RATE_CALL], ids=["IRR", "XIRR", "Rate"])
def test_the_solver_is_one_expression_not_a_cte_chain(dialect, call):
    sql = render(dialect, **call)
    assert "_fin_b" not in sql and "with " not in sql.lower()
    assert len(sql) < 4096, f"{dialect} {call['function_type']} rendered {len(sql)} characters"


@pytest.mark.parametrize("dialect", FOLD_DIALECTS)
def test_the_size_does_not_grow_with_n_iter(dialect):
    sixty = len(render(dialect, **{**IRR_CALL, "n_iter": "60"}))
    thousand = len(render(dialect, **{**IRR_CALL, "n_iter": "1000"}))
    assert sixty < 4096 and thousand < 4096
    assert thousand - sixty < 16, f"{dialect}: 60 rounds rendered {sixty} characters, 1000 rendered {thousand}"


def test_bigquery_keeps_the_cte_chain():
    """BigQuery has no array fold; its unrolled chain is the one place the CTEs remain."""
    sql = render("bigquery", **IRR_CALL)
    assert "_fin_b60" in sql and "_fin_b61" not in sql


# ---------------------------------------------------------------- compile errors


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("fn", ["IRR", "XIRR"])
def test_a_blank_value_list_is_a_compile_error(dialect, fn):
    with pytest.raises(CompilerError, match=f"Finance {fn}: select at least one cash-flow column"):
        render(dialect, function_type=fn, value_list="", date_list="d0")


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("zeros", ["0", "0, 0.0", " (0) ,-0, +.0", "((0.)),00", "0e0"])
def test_cash_flows_that_are_all_literal_zero_are_a_compile_error(dialect, zeros):
    with pytest.raises(CompilerError, match="Finance IRR: every cash-flow entry in value_list is a literal zero"):
        render(dialect, function_type="IRR", value_list=zeros)


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("not_zero", ["0,c1", "0.5", "-0.01", "zero"])
def test_a_column_or_a_non_zero_number_compiles(dialect, not_zero):
    assert "finance_result" in render(dialect, function_type="IRR", value_list=not_zero)


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("pmt, pv, fv", [("", "", ""), ("0", "", "(0.0)"), ("-0", "0", "0")])
def test_rate_with_nothing_to_solve_is_a_compile_error(dialect, pmt, pv, fv):
    with pytest.raises(CompilerError, match="Finance Rate: pmt, pv and fv are all blank or zero"):
        render(dialect, function_type="Rate", nper="nper", pmt=pmt, pv=pv, fv=fv)


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_rate_with_one_non_zero_input_compiles(dialect):
    assert "finance_result" in render(dialect, function_type="Rate", nper="nper", pmt="0", pv="pv", fv="")


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("fn, call", [("IRR", IRR_CALL), ("XIRR", XIRR_CALL), ("Rate", RATE_CALL)])
@pytest.mark.parametrize("n_iter", ["1001", "1500.0", "1e4"])
def test_more_than_a_thousand_rounds_is_a_compile_error(dialect, fn, call, n_iter):
    with pytest.raises(CompilerError, match=f"Finance {fn}: n_iter must be at most 1000; got {n_iter}"):
        render(dialect, **{**call, "n_iter": n_iter})


@pytest.mark.parametrize("dialect", FOLD_DIALECTS)
@pytest.mark.parametrize("n_iter, rounds", [("1000", "1000"), ("", "60"), ("0", "60"), ("-5", "60"), ("7", "7")])
def test_n_iter_up_to_a_thousand_is_rendered_as_given(dialect, n_iter, rounds):
    sql = render(dialect, **{**IRR_CALL, "n_iter": n_iter})
    assert f"({rounds})" in sql or f"(1, {rounds})" in sql or f"(0, {rounds})" in sql
