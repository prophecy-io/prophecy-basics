"""applyPythonV2 (the named form): Letters and Punctuation know the letters of every alphabet, as the SQL macro's
named form does; applyPython (version 1 gems) keeps its A-Z behaviour."""
from types import SimpleNamespace

import pytest
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from DataCleansing import DataCleansing

ROWS = [(1, "émoji ok"), (2, "Ünïcödé ñ ß Привет Ελλάδα 東京 한국"), (3, "Call: 555-1234! a_b €& “q”"),
        (4, "e\u0301x!")]


def v2_props(**kw):
    props = dict(textEmptyMode="leave", numberEmptyMode="leave", dateEmptyMode="leave", timeEmptyMode="leave",
                 replaceNullTextFields=False, replaceNullTextWith="NA", replaceNullForNumericFields=False,
                 replaceNullNumericWith=0, replaceNullDateFields=False, replaceNullDateWith="1970-01-01",
                 replaceNullTimeFields=False, replaceNullTimeWith="1970-01-01 00:00:00.0", lettersToKeep="",
                 numbersToKeep="", punctuationToKeep="", removeRowNullAllCols=False, removeColumnNullAllRows=False,
                 excludedColumns=None, columnNames=["a"], removeHtmlTags=False, removeInvisibleCharacters=False,
                 trimWhiteSpace=False, removeTabsLineBreaksAndDuplicateWhitespace=False, allWhiteSpace=False,
                 cleanLetters=False, cleanPunctuations=False, cleanNumbers=False, modifyCase="keepOriginal")
    props.update(kw)
    return SimpleNamespace(**props)


def run(spark, **kw):
    df = spark.createDataFrame(ROWS, StructType([StructField("id", IntegerType()), StructField("a", StringType())]))
    gem = DataCleansing()
    gem.props = v2_props(**kw)
    return {r["id"]: r["a"] for r in gem.applyPythonV2(spark, df).collect()}


@pytest.mark.parametrize("settings, expected", [
    (dict(cleanPunctuations=True),
     {1: "émoji ok", 2: "Ünïcödé ñ ß Привет Ελλάδα 東京 한국", 3: "Call 5551234 ab  q", 4: "e\u0301x"}),
    (dict(cleanPunctuations=True, punctuationToKeep="-"), {3: "Call 555-1234 ab  q"}),
    (dict(cleanLetters=True), {1: " ", 2: "      ", 3: ": 555-1234! _ €& “”", 4: "\u0301!"}),
    (dict(cleanLetters=True, lettersToKeep="éÜ"), {1: "é ", 2: "Üé      "}),
])
def test_v2_letters_and_punctuation_are_unicode(spark, settings, expected):
    out = run(spark, **settings)
    assert {k: out[k] for k in expected} == expected


def test_v1_punctuation_keeps_its_a_to_z_behaviour(spark, create_gem):
    df = spark.createDataFrame(ROWS, StructType([StructField("id", IntegerType()), StructField("a", StringType())]))
    gem = create_gem(columnNames=["a"], cleanPunctuations=True)
    out = {r["id"]: r["a"] for r in gem.applyPython(spark, df).collect()}
    assert (out[1], out[3]) == ("moji ok", "Call 5551234 a_b  q")
