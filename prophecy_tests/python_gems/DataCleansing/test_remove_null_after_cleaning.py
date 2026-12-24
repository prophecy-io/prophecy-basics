"""applyPythonV2 (the named form): "Remove rows / columns that are entirely NULL" look at the input and, with Blank to
NULL or 0 to NULL on, again at the cleaned values. The cases are those of test_v1_remove_null_after_cleaning.sql."""
from types import SimpleNamespace

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from DataCleansing import DataCleansing

SAMPLE = ("id int, name string, all_null string, all_blank string, amt int",
          [(1, "  ann lee ", None, "", None), (None,) * 5, (None, "", None, "", None), (4, "bob", None, "", 5)])
PAIRS = ("name string, amount int", [("x", 1), ("", None), (None, None), ("  ", None)])
ZEROS = ("name string, amount int, zeros int", [("a", 5, 0), ("u", 0, 0), (None, 0, 0), (None, None, None)])
FILL = ("name string, amount int", [("x", None), ("", None)])
BLANK_COLUMN = ("name string, amount int", [("", None), ("", 5)])
ZERO_COLUMN = ("name string, amount int", [(None, 0), ("a", None)])
BLANK = ("a string, b string", [("", None), ("", None)])
ALL_NULL = ("a string, b int", [(None, None), (None, None)])
ALL = "all"  # every column listed; None: "New input columns" on


def case(source, columns, text, number, expected_columns, expected_rows, trim=True, rows=True, cols=True):
    return source, columns, text, number, trim, rows, cols, expected_columns, expected_rows


CASES = {
    "sample_listed": case(SAMPLE, ALL, "blankToNull", "leave", ["id", "name", "amt"],
                          [(1, "ann lee", None), (4, "bob", 5)]),
    "sample_every": case(SAMPLE, None, "blankToNull", "leave", ["id", "name", "amt"],
                         [(1, "ann lee", None), (4, "bob", 5)]),
    "rows_only": case(SAMPLE, ALL, "blankToNull", "leave", ["id", "name", "all_null", "all_blank", "amt"],
                      [(1, "ann lee", None, None, None), (4, "bob", None, None, 5)], cols=False),
    "columns_only": case(SAMPLE, ALL, "blankToNull", "leave", ["id", "name", "amt"],
                         [(1, "ann lee", None), (None,) * 3, (None,) * 3, (4, "bob", 5)], rows=False),
    "blank_leave": case(PAIRS, ALL, "blankToNull", "leave", ["name", "amount"], [("x", 1)]),
    "spaces_no_trim": case(PAIRS, ALL, "blankToNull", "leave", ["name", "amount"], [("x", 1), ("  ", None)],
                           trim=False),
    "blank_fill_0": case(PAIRS, ALL, "blankToNull", "nullToZero", ["name", "amount"],
                         [("x", 1), (None, 0), (None, 0)]),
    "fill_fill": case(PAIRS, ALL, "nullToBlank", "nullToZero", ["name", "amount"], [("x", 1), ("", 0), ("", 0)]),
    "unselected_text": case(PAIRS, ["amount"], "blankToNull", "zeroToNull", ["name", "amount"],
                            [("x", 1), ("", None), ("  ", None)]),
    "zero_to_null": case(ZEROS, None, "leave", "zeroToNull", ["name", "amount"], [("a", 5), ("u", None)]),
    "unselected_value": case(ZEROS, ["amount", "zeros"], "leave", "zeroToNull", ["name", "amount"],
                             [("a", 5), ("u", None)]),
    "filled_column_gone": case(FILL, ALL, "blankToNull", "nullToZero", ["name"], [("x",)]),
    "blank_column_row_stays": case(BLANK_COLUMN, None, "blankToNull", "nullToZero", ["amount"], [(0,), (5,)]),
    "zero_column_row_stays": case(ZERO_COLUMN, ALL, "nullToBlank", "zeroToNull", ["name"], [("",), ("a",)]),
    "every_column_kept": case(BLANK, ALL, "blankToNull", "leave", ["a", "b"], [(None, None)] * 2, rows=False),
    "every_column_kept_input": case(ALL_NULL, ALL, "leave", "leave", ["a", "b"], [(None, None)] * 2, rows=False),
}


def schema_of(ddl):
    types = {"int": IntegerType(), "string": StringType()}
    return StructType([StructField(n, types[t]) for n, t in (part.split() for part in ddl.split(", "))])


@pytest.mark.parametrize("name", sorted(CASES))
def test_rows_and_columns_made_null_by_cleaning_are_removed(spark, name):
    (ddl, data), columns, text, number, trim, rows, cols, expected_columns, expected_rows = CASES[name]
    df = spark.createDataFrame(data, schema_of(ddl))
    gem = DataCleansing()
    gem.props = SimpleNamespace(
        textEmptyMode=text, numberEmptyMode=number, dateEmptyMode="leave", timeEmptyMode="leave",
        replaceNullTextFields=False, replaceNullTextWith="NA", replaceNullForNumericFields=False,
        replaceNullNumericWith=0, replaceNullDateFields=False, replaceNullDateWith="1970-01-01",
        replaceNullTimeFields=False, replaceNullTimeWith="1970-01-01 00:00:00.0", lettersToKeep="", numbersToKeep="",
        punctuationToKeep="", removeRowNullAllCols=rows, removeColumnNullAllRows=cols,
        excludedColumns=[] if columns is None else None, columnNames=df.columns if columns == ALL else columns,
        removeHtmlTags=False, removeInvisibleCharacters=False, trimWhiteSpace=trim,
        removeTabsLineBreaksAndDuplicateWhitespace=False, allWhiteSpace=False, cleanLetters=False,
        cleanPunctuations=False, cleanNumbers=False, modifyCase="keepOriginal")
    out = gem.applyPythonV2(spark, df)
    assert out.columns == expected_columns
    assert sorted(map(repr, map(tuple, out.collect()))) == sorted(map(repr, expected_rows))
