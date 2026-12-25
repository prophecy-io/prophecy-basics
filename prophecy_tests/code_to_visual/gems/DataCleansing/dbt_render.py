"""Render the project's dbt macros with plain Jinja, the way dbt would for one warehouse, without a connection.

Emulates what the macros use of dbt: return(), adapter.dispatch (<warehouse>__ then default__), target.type,
fromjson/tojson, log, the `do` and loop-control extensions. Calls made only when the model runs (execute,
adapter.get_columns_in_relation, run_query) are given by the caller, so the static path is rendered by default.
"""
import glob
import json
import os

import jinja2

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
MACROS = os.path.join(ROOT, "macros")


_COMPILED = {}  # path -> (mtime, compiled code): parsing every macro file takes a second


def _compiled(env, path):
    mtime = os.path.getmtime(path)
    if _COMPILED.get(path, (None,))[0] != mtime:
        _COMPILED[path] = (mtime, env.compile(open(path).read()))
    return _COMPILED[path][1]


class _Return(Exception):
    def __init__(self, value):
        super().__init__()
        self.value = value


def _return(value):
    raise _Return(value)


class _Namespace:
    pass


class _Adapter:
    def __init__(self, renderer):
        self._r = renderer

    def dispatch(self, name, package=None):
        ns = self._r.ns
        for candidate in (self._r.target + "__" + name, "default__" + name, name):
            if hasattr(ns, candidate):
                return getattr(ns, candidate)
        raise AttributeError(name)

    def get_columns_in_relation(self, relation):
        return self._r.get_columns(relation)


class Renderer:
    def __init__(self, target, execute=False, get_columns=None, run_query=None, macro_files=None):
        self.target = target
        self.get_columns = get_columns or (lambda relation: [])
        self.ns = _Namespace()
        self.env = jinja2.Environment(extensions=["jinja2.ext.do", "jinja2.ext.loopcontrols"])
        self.env.globals.update({
            "return": _return, "adapter": _Adapter(self), "execute": execute, "prophecy_basics": self.ns,
            "target": {"type": target}, "fromjson": json.loads, "tojson": json.dumps,
            "log": lambda *a, **k: "", "run_query": run_query or (lambda sql: None),
        })
        for path in macro_files or sorted(glob.glob(os.path.join(MACROS, "*.sql"))):
            try:
                code = _compiled(self.env, path)
                module = self.env.template_class.from_code(self.env, code, self.env.make_globals(None)).module
            except Exception:  # a file with syntax only dbt knows; not needed by the macros rendered here
                continue
            for name in dir(module):
                value = getattr(module, name)
                if isinstance(value, jinja2.runtime.Macro):
                    setattr(self.ns, name, self._wrap(value))

    @staticmethod
    def _wrap(macro):
        def call(*args, **kwargs):
            try:
                return macro(*args, **kwargs)
            except _Return as r:
                return r.value
        return call

    def render(self, code):
        """The SQL of a gem call such as `{{ prophecy_basics.DataCleansing(...) }}`."""
        return self.env.from_string(code).render()


class Column:
    """What adapter.get_columns_in_relation gives: a name and the warehouse's data_type."""

    def __init__(self, name, data_type):
        self.name = name
        self.data_type = data_type
