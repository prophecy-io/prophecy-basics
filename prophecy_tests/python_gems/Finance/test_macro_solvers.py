"""The SQL macro's solvers (IRR, XIRR, Rate) render one fold expression, not a CTE chain.

The macro used to unroll the bisection into three CTEs per round, about 185 nested
CTEs for the default 60 rounds. DuckDB 1.4 binds those recursively and overflows a
1 MiB thread stack, which is what crashed the SQL editor's schema check. These tests
render macros/Finance.sql with plain jinja2 (stubbing the two dbt helpers it uses) and
run the DuckDB rendering on a 1 MiB thread with duckdb 1.4.0, the version pinned in
requirements.txt.
"""

import os
import subprocess
import sys
import textwrap
import threading

import duckdb
import jinja2
import pytest

from test_solvers_match_sql import IRR_FROM_SQL, RATE_FROM_SQL, XIRR_FROM_SQL, XIRR_UNEVEN_FROM_SQL

MACRO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "macros", "Finance.sql")
ARGS = ["relation_name", "function_type", "output_column", "rate", "nper", "pmt", "pv", "fv",
        "pay_type", "principal", "value_list", "date_list", "begin_value", "end_value", "periods",
        "nominal_rate", "effect_rate", "npery", "finance_rate", "reinvest_rate", "lo_bound",
        "hi_bound", "n_iter"]
FOLD_DIALECTS = ["duckdb", "default", "snowflake"]
ALL_DIALECTS = FOLD_DIALECTS + ["bigquery"]
ONE_MIB = 1024 * 1024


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


def render(dialect, **kwargs):
    """Render <dialect>__Finance the way dbt would, and hand back the SQL."""
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    helpers = {"return": _return, "exceptions": _Exceptions}
    with open(MACRO) as f:
        module = env.from_string(f.read()).make_module(helpers)
    macro = getattr(module, f"{dialect}__Finance")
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
SRC = """create table src as select
    -1000.0::double as out, 500.0::double as f1, 500.0::double as f2, 500.0::double as f3,
    1100.0::double as cash, date '2024-01-01' as d0, date '2024-12-31' as d1,
    300.0::double as c1, 800.0::double as c2, date '2024-04-15' as e1, date '2025-02-10' as e2,
    10.0::double as nper, -1295.05::double as pmt, 10000.0::double as pv, 0.0::double as fv"""


def on_small_stack(fn):
    """Run fn on a thread with a 1 MiB stack, as the SQL editor's worker threads have."""
    result = {}

    def target():
        try:
            result["value"] = fn()
        except BaseException as e:  # hand the failure back to the test thread
            result["error"] = e

    previous = threading.stack_size(ONE_MIB)
    try:
        t = threading.Thread(target=target)
        t.start()
    finally:
        threading.stack_size(previous)
    t.join()
    if "error" in result:
        raise result["error"]
    return result["value"]


def run_duckdb(sql, setup=SRC):
    def go():
        con = duckdb.connect()
        con.execute(setup)
        return con.execute(sql).fetchall()
    return on_small_stack(go)


# ---------------------------------------------------------------- shape


@pytest.mark.parametrize("dialect", FOLD_DIALECTS)
@pytest.mark.parametrize("call", [IRR_CALL, XIRR_CALL, RATE_CALL], ids=["IRR", "XIRR", "Rate"])
def test_the_solver_is_one_expression_not_a_cte_chain(dialect, call):
    sql = render(dialect, **call)
    assert "_fin_b" not in sql and "with " not in sql.lower()
    assert len(sql) < 4096, f"{dialect} {call['function_type']} rendered {len(sql)} characters"


@pytest.mark.parametrize("dialect", FOLD_DIALECTS)
def test_the_size_does_not_grow_with_n_iter(dialect):
    assert len(render(dialect, **{**IRR_CALL, "n_iter": "1000"})) == len(render(dialect, **{**IRR_CALL, "n_iter": "60"})) + 2


def test_bigquery_keeps_the_cte_chain():
    """BigQuery has no array fold; its unrolled chain is the one place the CTEs remain."""
    sql = render("bigquery", **IRR_CALL)
    assert "_fin_b60" in sql and "_fin_b61" not in sql


@pytest.mark.parametrize("dialect", ["duckdb", "default"])
def test_lambda_variables_are_namespaced(dialect):
    """Plain acc / i would collide with source columns of the same name."""
    sql = render(dialect, **IRR_CALL)
    assert "_fin_acc" in sql and "(acc" not in sql and " acc." not in sql


# ---------------------------------------------------------------- compile errors


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("fn", ["IRR", "XIRR"])
def test_a_blank_value_list_is_a_compile_error(dialect, fn):
    with pytest.raises(CompilerError, match=f"Finance {fn}: select at least one cash-flow column"):
        render(dialect, function_type=fn, value_list="", date_list="d0")


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("zeros", ["0", "0, 0.0", " (0) ,-0, +.0", "((0.)),00"])
def test_cash_flows_that_are_all_literal_zero_are_a_compile_error(dialect, zeros):
    with pytest.raises(CompilerError, match="Finance IRR: every cash-flow entry in value_list is a literal zero"):
        render(dialect, function_type="IRR", value_list=zeros)


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
@pytest.mark.parametrize("not_zero", ["0e0", "0,c1", "0.5", "-0.01", "zero"])
def test_anything_but_a_plain_literal_zero_compiles(dialect, not_zero):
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
def test_more_than_a_thousand_rounds_is_a_compile_error(dialect, fn, call):
    with pytest.raises(CompilerError, match=f"Finance {fn}: n_iter must be between 1 and 1000; got 1001"):
        render(dialect, **{**call, "n_iter": "1001"})


@pytest.mark.parametrize("dialect", FOLD_DIALECTS)
@pytest.mark.parametrize("n_iter, rounds", [("1000", "1000"), ("", "60"), ("0", "60"), ("-5", "60"), ("7", "7")])
def test_n_iter_up_to_a_thousand_is_rendered_as_given(dialect, n_iter, rounds):
    sql = render(dialect, **{**IRR_CALL, "n_iter": n_iter})
    assert f"({rounds})" in sql or f"(1, {rounds})" in sql or f"(0, {rounds})" in sql


# ---------------------------------------------------------------- DuckDB results on a 1 MiB stack


def test_irr_on_a_small_stack_matches_the_constant():
    assert run_duckdb(render("duckdb", **IRR_CALL) + " order by 1")[0][-1] == IRR_FROM_SQL


def test_xirr_on_a_small_stack_matches_the_constant():
    assert run_duckdb(render("duckdb", **XIRR_CALL))[0][-1] == XIRR_FROM_SQL


def test_xirr_with_uneven_gaps_matches_the_constant():
    sql = render("duckdb", function_type="XIRR", value_list="out,c1,c2", date_list="d0,e1,e2", n_iter="60")
    assert run_duckdb(sql)[0][-1] == XIRR_UNEVEN_FROM_SQL


def test_rate_on_a_small_stack_matches_the_constant():
    assert run_duckdb(render("duckdb", **RATE_CALL))[0][-1] == RATE_FROM_SQL


def test_a_thousand_rounds_on_a_small_stack():
    got = run_duckdb(render("duckdb", **{**IRR_CALL, "n_iter": "1000"}))[0][-1]
    assert got == pytest.approx(IRR_FROM_SQL, abs=1e-12)


def test_every_input_column_survives_and_the_result_is_appended():
    con = duckdb.connect()
    con.execute(SRC)
    cur = con.execute(render("duckdb", **IRR_CALL))
    names = [d[0] for d in cur.description]
    assert names[-1] == "finance_result"
    assert names[:-1] == [d[0] for d in con.execute("select * from src").description]


def test_null_inputs_give_null():
    """A NULL cash flow or Rate input gives NULL, as applyPython does, not the lower bound."""
    setup = """create table src as select * from (values
        (1, -1000.0, 500.0, 500.0, 500.0, 10.0, -1295.05, 10000.0, 0.0),
        (2, -1000.0, null, 500.0, 500.0, null, -1295.05, 10000.0, 0.0),
        (3, -1000.0, 500.0, 500.0, 500.0, 10.0, -1295.05, 10000.0, null)
    ) t(k, out, f1, f2, f3, nper, pmt, pv, fv)"""
    irr = run_duckdb(render("duckdb", **IRR_CALL) + " order by k", setup)
    assert [r[-1] for r in irr] == [IRR_FROM_SQL, None, IRR_FROM_SQL]
    rate = run_duckdb(render("duckdb", **RATE_CALL) + " order by k", setup)
    assert [r[-1] for r in rate] == [RATE_FROM_SQL, None, None]


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_every_dialect_renders_the_null_guard(dialect):
    assert "(out) is null or (f1) is null or (f2) is null or (f3) is null" in render(dialect, **IRR_CALL)
    assert "(nper) is null or (pmt) is null or (pv) is null or (fv) is null or (0) is null" in render(dialect, **RATE_CALL)


def test_source_columns_named_like_the_solver_state_are_not_shadowed():
    """Columns acc, i, lo, hi and flo must not collide with the fold's own names."""
    setup = ("create table src as select -1000.0::double as acc, 500.0::double as i,"
             " 500.0::double as lo, 500.0::double as hi, 42.0::double as flo")
    sql = render("duckdb", function_type="IRR", value_list="acc,i,lo,hi", n_iter="60")
    assert run_duckdb(sql, setup)[0] == (-1000.0, 500.0, 500.0, 500.0, 42.0, IRR_FROM_SQL)


@pytest.mark.skipif(duckdb.__version__ != "1.4.0", reason="the 1 MiB overflow is specific to duckdb 1.4.0")
def test_the_old_cte_chain_overflows_a_small_stack():
    """Guards the test above: without the fold, the same query crashes DuckDB 1.4.0 at 1 MiB.

    BigQuery still renders the old chain; with EXCLUDE for EXCEPT it is exactly what the
    DuckDB macro used to emit. It runs in a child process because the overflow is a
    segfault, which would take pytest down with it.
    """
    old = render("bigquery", **IRR_CALL).replace("EXCEPT (", "EXCLUDE (")
    child = textwrap.dedent(f"""
        import sys, threading, duckdb
        sql, setup = sys.stdin.read().split("\\0")
        done = []
        def go():
            con = duckdb.connect()
            con.execute(setup)
            done.append(con.execute(sql).fetchall())
        threading.stack_size({ONE_MIB})
        t = threading.Thread(target=go)
        t.start()
        t.join()
        sys.exit(0 if done else 2)
    """)
    proc = subprocess.run([sys.executable, "-c", child], input=old + "\0" + SRC,
                          capture_output=True, text=True, timeout=300)
    assert proc.returncode != 0, f"old chain survived a 1 MiB stack: {proc.stdout[-200:]}"
