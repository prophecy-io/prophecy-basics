"""Regex Parse: one entry per capturing group, numbered like the regex engine numbers them."""
import re

import pytest


@pytest.fixture
def groups(project):
    gem = project.gems[("prophecy_basics", "Regex")].instance
    return gem.extract_capturing_groups


@pytest.mark.parametrize("pattern, expected", [
    (r"(a(b))(c)", ["(a(b))", "(b)", "(c)"]),
    (r"(?P<year>\d{4})-(\d{2})", [r"(?P<year>\d{4})", r"(\d{2})"]),
    (r"(?<year>\d{4})-(\d{2})", [r"(?<year>\d{4})", r"(\d{2})"]),
    (r"[(](\d+)[)]", [r"(\d+)"]),
    (r"[^]](a)", ["(a)"]),
    (r"[]](a)", ["(a)"]),
    (r"[\]](a)", ["(a)"]),
    (r"(?P<n>a)(?P=n)(b)", ["(?P<n>a)", "(b)"]),
    (r"\\(\d+)", [r"(\d+)"]),
    (r"\((a)\)", ["(a)"]),
    (r"(?:x)(y)", ["(y)"]),
    (r"(?i)(a)", ["(a)"]),
    (r"(?i:a)(b)", ["(b)"]),
    (r"(?=x)(?!y)(?<=z)(?<!w)(?>v)(u)", ["(u)"]),
    (r"(?>(a))", ["(a)"]),
    (r"(a)|(b)", ["(a)", "(b)"]),
    (r"", []),
])
def test_groups_in_order_of_opening_parenthesis(groups, pattern, expected):
    assert groups(pattern) == expected


@pytest.mark.parametrize("pattern", [
    r"(a(b))(c)",
    r"((a)(b))(c)",
    r"(?P<n>a)(b)",
    r"[(](a)[)]",
    r"[^(](a)",
    r"[]()](a)",
    r"\\(a)",
    r"\\\((a)",
    r"(?:a)(b)(?:c(d))",
    r"(?i)(a)",
    r"(?i:(a))",
    r"(?=(a))(b)",
    r"(?<=(a))(b)",
    r"(?<!a)(b)",
    r"(a)|(b)|(c(d))",
    r"[a-z]+(\d+)([.])?",
    r"x",
])
def test_count_matches_the_regex_engine(groups, pattern):
    assert len(groups(pattern)) == re.compile(pattern).groups
