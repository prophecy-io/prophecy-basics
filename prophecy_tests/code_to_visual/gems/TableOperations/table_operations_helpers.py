"""Shared helpers for the TableOperations tests.

run_sql renders macros/TableOperations.sql with jinja2, feeds it the call that
apply() writes, and returns the statements run_query receives.
"""
import os

import jinja2

import code_to_visual_runner as c2v

MACRO = os.path.join(c2v.find_project_dir(__file__), "macros", "TableOperations.sql")
TARGET = "`main`.`sales`.`orders`"


class CompilerError(Exception):
    pass


def gem_of(project):
    return project.gems[("prophecy_basics", "TableOperations")].instance


def props(gem, **values):
    base = dict(catalog="main", database="sales", tableName="orders", isCatalogEnabled=True)
    return gem.TableOperationsProperties(**{**base, **values})


def diagnostics(gem, properties):
    from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    component = Component(id="c1", component="TableOperations", metadata=SqlNodeMetadata(label="TableOperations"),
                          ports=NodePorts(inputs=[], outputs=[]), properties=properties)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [(d.path, d.severity.name) for d in gem.validate(context, component)]


def errors(gem, properties):
    return [path for path, severity in diagnostics(gem, properties) if severity == "Error"]


def render(code, flags_which="run", execute=True):
    """Render a TableOperations call; return the statements passed to run_query."""
    queries = []
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    module = None

    class Adapter:
        @staticmethod
        def dispatch(name, package):
            return getattr(module, f"default__{name}")

    class Exceptions:
        @staticmethod
        def raise_compiler_error(message):
            raise CompilerError(message)

    class Flags:
        WHICH = flags_which

    env.globals.update(adapter=Adapter, run_query=queries.append, log=lambda *a, **k: "",
                       exceptions=Exceptions, flags=Flags, execute=execute,
                       **{"return": lambda value: ""})
    with open(MACRO) as f:
        module = env.from_string(f.read()).make_module()
    env.from_string(code).render(prophecy_basics=module)
    return queries


def run_sql(gem, properties):
    """The single statement run_query receives for apply()'s code."""
    queries = render(gem.apply(properties))
    assert len(queries) == 1, queries
    return queries[0]
