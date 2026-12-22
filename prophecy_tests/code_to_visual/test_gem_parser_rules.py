"""
Python that Prophecy's gem parser rejects, checked on every file in gems/.

Prophecy parses each gem file with its own Python parser. Code that Python accepts can still fail there, and one gem
that fails takes the whole package out of the palette. The shapes it rejects:

1. An `x if c else y` as the element of a comprehension or generator (or a dict comprehension's key or value): when
   it splits a long generator over lines it casts the element to an assignment target ("IfExp cannot be cast to
   BaseAssignTargetExpression"). Put the condition in a helper function and call it instead.
2. An f-string followed by two or more implicitly joined strings (f"a" f"b" "c"): the parser joins an f-string with one
   more piece only. Build the text in a variable instead.
3. A class with a base whose __init__ does anything but annotated assignments (Prophecy reads them as the fields):
   "Expecting assignment with type annotation". Give the class no __init__ and read self.args instead.
4. A dataclass field typed with a generic other than Optional/List (Dict[str, str] has no property kind), or, in the
   MacroProperties class, a default_factory other than list or a lambda ("Missing required default value").
5. A dataclass field typed with an Optional nested inside an Optional (Optional[List[Optional[str]]]): the field gets
   no property kind and the parser fails with "None.get" (PyPropertiesSpecParser), so the gem is left out of the
   palette ("Gem not found"). Use Optional[List[str]], or List[Optional[str]] = field(default_factory=list).
6. A generator expression in its own parentheses ((x for x in y), next((x for x in y), None)): "in expected or >>
   expected" at `for`. A generator is read only as the sole argument of a call (any(x for x in y)); use a loop or a
   list comprehension instead.

Rule 1 is stricter than Prophecy's parser, which only fails when the line is long enough to be split.
"""
import ast
import io
import os
import tokenize

import pytest

GEMS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "gems"))

# (file, function) pairs that already use rule 1's shape and parse today because their line is short. Don't add more.
KNOWN_SHORT_GENERATORS = {("TableOperations.py", "_with_port_hints")}


def _gem_files():
    return sorted(f for f in os.listdir(GEMS_DIR) if f.endswith(".py") and not f.startswith("__"))


def _conditional_elements(path):
    """(line, function, kind) of every comprehension element that is an `x if c else y`."""
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    found = []

    def visit(node, function):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        elements = []
        if isinstance(node, (ast.GeneratorExp, ast.ListComp, ast.SetComp)):
            elements = [node.elt]
        elif isinstance(node, ast.DictComp):
            elements = [node.key, node.value]
        for element in elements:
            if isinstance(element, ast.IfExp):
                found.append((node.lineno, function, type(node).__name__))
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(tree, None)
    return found


def _string_runs(path):
    """Runs of implicitly joined string literals, each a list of (line, is_fstring)."""
    source = open(path, encoding="utf-8").read()
    runs, run, depth = [], [], 0
    fstring_start = getattr(tokenize, "FSTRING_START", None)  # Python 3.12+ splits f-strings into several tokens
    fstring_end = getattr(tokenize, "FSTRING_END", None)
    for tok in tokenize.generate_tokens(io.StringIO(source).readline):
        if fstring_start is not None and tok.type == fstring_start:
            if depth == 0:
                run.append((tok.start[0], True))
            depth += 1
            continue
        if fstring_end is not None and tok.type == fstring_end:
            depth -= 1
            continue
        if depth:
            continue
        if tok.type == tokenize.STRING:
            prefix = tok.string[: len(tok.string) - len(tok.string.lstrip("rRbBuUfF"))].lower()
            run.append((tok.start[0], "f" in prefix))
        elif tok.type in (tokenize.NL, tokenize.COMMENT):
            continue
        else:
            if run:
                runs.append(run)
            run = []
    if run:
        runs.append(run)
    return runs


@pytest.mark.parametrize("gem", _gem_files())
def test_no_conditional_comprehension_elements(gem):
    found = [(line, function, kind) for line, function, kind in _conditional_elements(os.path.join(GEMS_DIR, gem))
             if (gem, function) not in KNOWN_SHORT_GENERATORS]
    assert not found, (
        f"{gem}: a comprehension element is an `x if c else y`, which Prophecy's gem parser can't format; call a helper "
        f"function instead: {found}")


@pytest.mark.parametrize("gem", _gem_files())
def test_no_fstring_joined_with_two_more_strings(gem):
    bad = []
    for run in _string_runs(os.path.join(GEMS_DIR, gem)):
        for i, (line, is_fstring) in enumerate(run):
            if is_fstring and len(run) - i >= 3:
                bad.append(line)
                break
    assert not bad, (
        f"{gem}: an f-string joined with two or more following strings, which Prophecy's gem parser rejects; join at most "
        f"one more string after an f-string: lines {bad}")


def _init_with_other_statements(path):
    """Classes with one base whose __init__ holds anything but annotated assignments (Prophecy reads them as fields)."""
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    bad = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and len(node.bases) == 1:
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == "__init__":
                    if any(not isinstance(stmt, ast.AnnAssign) for stmt in item.body):
                        bad.append((node.lineno, node.name))
    return bad


def _unsupported_dataclass_fields(path):
    """Dataclass fields Prophecy's property parser can't read: a typing generic other than Optional/List (Dict[...] has
    no property kind, use dict), or in the gem's MacroProperties class a default_factory other than list or a lambda
    (nested property classes may use a class as the factory; Prophecy accepts those)."""
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    bad = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.ClassDef) and any(
                (isinstance(d, ast.Name) and d.id == "dataclass") or
                (isinstance(d, ast.Call) and getattr(d.func, "id", None) == "dataclass") for d in node.decorator_list)):
            continue
        for item in node.body:
            if not isinstance(item, ast.AnnAssign) or not isinstance(item.target, ast.Name):
                continue
            for sub in ast.walk(item.annotation):
                if isinstance(sub, ast.Subscript) and isinstance(sub.value, ast.Name) and \
                        sub.value.id not in ("Optional", "List", "list"):
                    bad.append((item.lineno, item.target.id, sub.value.id))
            for sub in ast.walk(item.annotation):
                if isinstance(sub, ast.Subscript) and getattr(sub.value, "id", None) == "Optional" and any(
                        isinstance(inner, ast.Subscript) and getattr(inner.value, "id", None) == "Optional"
                        for inner in ast.walk(sub.slice)):
                    bad.append((item.lineno, item.target.id, "Optional in Optional"))
                    break
            value = item.value
            main_properties = any(getattr(base, "id", None) == "MacroProperties" for base in node.bases)
            if main_properties and isinstance(value, ast.Call) and getattr(value.func, "id", None) == "field":
                for kw in value.keywords:
                    if kw.arg == "default_factory" and not (
                            isinstance(kw.value, ast.Lambda) or (isinstance(kw.value, ast.Name) and kw.value.id == "list")):
                        bad.append((item.lineno, item.target.id, "default_factory"))
    return bad


@pytest.mark.parametrize("gem", _gem_files())
def test_no_init_with_statements_in_a_subclass(gem):
    bad = _init_with_other_statements(os.path.join(GEMS_DIR, gem))
    assert not bad, (
        f"{gem}: a class with a base has an __init__ that does more than annotated assignments, which Prophecy's gem parser "
        f"rejects: {bad}")


@pytest.mark.parametrize("gem", _gem_files())
def test_dataclass_fields_prophecy_can_read(gem):
    bad = _unsupported_dataclass_fields(os.path.join(GEMS_DIR, gem))
    assert not bad, (
        f"{gem}: dataclass fields Prophecy's property parser can't read (use dict for Dict[...], and "
        f"field(default_factory=list) or field(default_factory=lambda: X())): {bad}")


def _parenthesized_generators(path):
    """(line, function) of every generator expression that is not the sole argument of a call."""
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    sole = {id(n.args[0]) for n in ast.walk(tree)
            if isinstance(n, ast.Call) and len(n.args) == 1 and not n.keywords and isinstance(n.args[0], ast.GeneratorExp)}
    found = []

    def visit(node, function):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        if isinstance(node, ast.GeneratorExp) and id(node) not in sole:
            found.append((node.lineno, function))
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(tree, None)
    return found


@pytest.mark.parametrize("gem", _gem_files())
def test_no_parenthesized_generators(gem):
    bad = _parenthesized_generators(os.path.join(GEMS_DIR, gem))
    assert not bad, (
        f"{gem}: a generator expression that is not the sole argument of a call, which Prophecy's gem parser rejects "
        f"(use a loop or a list comprehension): {bad}")


def test_rules_catch_the_shapes_that_broke_union_and_pivot(tmp_path):
    (tmp_path / "Bad.py").write_text(
        "def apply(rs):\n"
        "    a = ', '.join('none' if r is None else str(r) for r in rs)\n"
        "    b = {k: ('' if v is None else v) for k, v in rs}\n"
        "    c = (f'x {a}' f'{b}' '; y')\n"
        "    return a, b, c\n")
    found = _conditional_elements(str(tmp_path / "Bad.py"))
    assert [(line, kind) for line, _, kind in found] == [(2, "GeneratorExp"), (3, "DictComp")]
    runs = [r for r in _string_runs(str(tmp_path / "Bad.py")) if len(r) >= 3]
    assert runs and runs[0][0] == (4, True)
    (tmp_path / "Bad2.py").write_text(
        "from dataclasses import dataclass, field\n"
        "from typing import Dict, Optional\n"
        "class Refused(Exception):\n"
        "    def __init__(self, message):\n"
        "        super().__init__(message)\n"
        "@dataclass\n"
        "class Row(MacroProperties):\n"
        "    sources: Optional[Dict[str, str]] = None\n"
        "    out: Row = field(default_factory=Row)\n"
        "    _inputRelations: Optional[List[Optional[str]]] = None\n"
        "    fine: List[Optional[str]] = field(default_factory=list)\n"
        "    alsoFine: Optional[List[str]] = None\n")
    assert _init_with_other_statements(str(tmp_path / "Bad2.py")) == [(3, "Refused")]
    assert _unsupported_dataclass_fields(str(tmp_path / "Bad2.py")) == [
        (8, "sources", "Dict"), (9, "out", "default_factory"), (10, "_inputRelations", "Optional in Optional")]
    (tmp_path / "Bad3.py").write_text(
        "def find(fields, c):\n"
        "    ok = any(f == c for f in fields)\n"
        "    return next((f for f in fields if f == c), None), ok\n")
    assert _parenthesized_generators(str(tmp_path / "Bad3.py")) == [(3, "find")]
