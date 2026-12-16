"""Renders macros/Union.sql the way dbt does, without dbt: adapter.dispatch, adapter.quote,
adapter.get_columns_in_relation, return(), log, execute, fromjson and exceptions.raise_compiler_error are emulated.
Copied from Pivot's pivot_render.py. Used by the Union SQL tests (DuckDB here, the warehouses through the SQL text).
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


QUOTE = {"databricks": "`", "bigquery": "`", "snowflake": '"', "duckdb": '"'}


def render(dialect, args, columns_of=None, execute=True, macro_files=("Union.sql", "prophecy_gem_config_error.sql"), logs=None, kwargs=None):
    """SQL of ``prophecy_basics.Union(*args)`` for ``dialect`` (databricks, bigquery, snowflake, duckdb).

    ``columns_of(relation) -> [column names]`` answers adapter.get_columns_in_relation; ``logs`` collects log().
    """
    env, ctx, call = _context(dialect, None, execute, macro_files, columns_of, logs)
    return call("Union")(*args, **(kwargs or {}))


def render_code(dialect, code, columns_of=None, execute=True, macro_files=("Union.sql", "prophecy_gem_config_error.sql"), extra=None, logs=None):
    """``code`` (e.g. what the gem's apply() writes, ``{{ prophecy_basics.Union(...) }}``) rendered as dbt would."""
    env, ctx, call = _context(dialect, None, execute, macro_files, columns_of, logs)
    return env.from_string(code).render({**ctx, **(extra or {})})


def _context(dialect, run_query, execute, macro_files, columns_of=None, logs=None):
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

    def quote(name):
        return QUOTE[dialect] + str(name) + QUOTE[dialect]

    def get_columns(relation):
        if columns_of is None:
            raise CompilerError(f"get_columns_in_relation called without a warehouse: {relation}")
        return [types.SimpleNamespace(name=n, column=n) for n in columns_of(relation)]

    def log(message, info=False):
        if logs is not None:
            logs.append(message)
        return ""

    def rq(sql):
        if run_query is None:
            raise CompilerError("run_query called without a warehouse: " + sql)
        return _Result(run_query(sql))

    ctx = {
        "prophecy_basics": Namespace(),
        "adapter": types.SimpleNamespace(dispatch=dispatch, quote=quote, get_columns_in_relation=get_columns),
        "log": log,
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
