"""Renders macros/Pivot.sql the way dbt does, without dbt: adapter.dispatch, return(), run_query, execute,
modules.re, fromjson and exceptions.raise_compiler_error are emulated. Used by the Pivot SQL tests (DuckDB here,
the warehouses through any ``run_query`` callable).
"""
import json
import os
import re
import types

import jinja2

MACROS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "..", "macros")

DIALECT_PREFIX = {"databricks": "default", "bigquery": "bigquery", "snowflake": "snowflake", "duckdb": "duckdb"}


class CompilerError(Exception):
    pass


class _Return(Exception):
    def __init__(self, value):
        super().__init__("return")
        self.value = value


class _Result:
    def __init__(self, rows):
        self.rows = rows


def render(dialect, args, run_query=None, execute=True, macro_files=("Pivot.sql",)):
    """SQL of ``prophecy_basics.Pivot(*args)`` for ``dialect`` (databricks, bigquery, snowflake, duckdb).

    ``run_query(sql) -> list of rows`` answers the "All values" query.
    """
    env, ctx, call = _context(dialect, run_query, execute, macro_files)
    return call("Pivot")(*args)


def render_code(dialect, code, run_query=None, execute=True, macro_files=("Pivot.sql",), extra=None):
    """``code`` (e.g. what the gem's apply() writes, ``{{ prophecy_basics.Pivot(...) }}``) rendered as dbt would."""
    env, ctx, call = _context(dialect, run_query, execute, macro_files)
    return env.from_string(code).render({**ctx, **(extra or {})})


def _context(dialect, run_query, execute, macro_files):
    source = "\n".join(open(os.path.join(MACROS, f)).read() for f in macro_files)
    env = jinja2.Environment(extensions=["jinja2.ext.do"], undefined=jinja2.StrictUndefined)
    holder = {}

    def call(name):
        macro = getattr(holder["module"], name)

        def wrapped(*a, **k):
            try:
                return str(macro(*a, **k))
            except _Return as r:
                return r.value
        return wrapped

    class Namespace:
        def __getattr__(self, name):
            return call(name)

    def dispatch(name, package=None):
        prefix = DIALECT_PREFIX[dialect]
        for candidate in (f"{prefix}__{name}", f"default__{name}"):
            if hasattr(holder["module"], candidate):
                return call(candidate)
        raise CompilerError(f"no implementation of {name} for {dialect}")

    def do_return(value):
        raise _Return(value)

    def raise_compiler_error(message):
        raise CompilerError(message)

    def rq(sql):
        if run_query is None:
            raise CompilerError("run_query called without a warehouse: " + sql)
        return _Result(run_query(sql))

    ctx = {
        "prophecy_basics": Namespace(),
        "adapter": types.SimpleNamespace(dispatch=dispatch),
        "return": do_return,
        "exceptions": types.SimpleNamespace(raise_compiler_error=raise_compiler_error),
        "modules": types.SimpleNamespace(re=re),
        "fromjson": json.loads,
        "tojson": json.dumps,
        "execute": execute,
        "run_query": rq,
    }
    template = env.from_string(source)
    holder["module"] = template.make_module(vars=ctx)
    return env, ctx, call
