"""applyPythonV2 (the named form): "NULL to custom" on time columns fills every timestamp, TIMESTAMP and
TIMESTAMP_NTZ, and the column keeps its type."""
import datetime
from types import SimpleNamespace

import pytest
from pyspark.sql.types import StructType, StructField, IntegerType, TimestampType
from DataCleansing import DataCleansing

TimestampNTZType = pytest.importorskip("pyspark.sql.types").__dict__.get("TimestampNTZType")


def v2_props(**kw):
    props = dict(textEmptyMode="leave", numberEmptyMode="leave", dateEmptyMode="leave", timeEmptyMode="nullToCustom",
                 replaceNullTextFields=False, replaceNullTextWith="NA", replaceNullForNumericFields=False,
                 replaceNullNumericWith=0, replaceNullDateFields=False, replaceNullDateWith="1970-01-01",
                 replaceNullTimeFields=False, replaceNullTimeWith="1970-01-01 00:00:00.0", lettersToKeep="",
                 numbersToKeep="", punctuationToKeep="", removeRowNullAllCols=False, removeColumnNullAllRows=False,
                 excludedColumns=None, columnNames=["ts", "ntz"], removeHtmlTags=False, removeInvisibleCharacters=False,
                 trimWhiteSpace=False, removeTabsLineBreaksAndDuplicateWhitespace=False, allWhiteSpace=False,
                 cleanLetters=False, cleanPunctuations=False, cleanNumbers=False, modifyCase="keepOriginal")
    props.update(kw)
    return SimpleNamespace(**props)


@pytest.mark.skipif(TimestampNTZType is None, reason="needs pyspark with TIMESTAMP_NTZ (3.4+)")
@pytest.mark.parametrize("columns", [dict(columnNames=["ts", "ntz"]), dict(columnNames=None, excludedColumns=[]),
                                     dict(removeColumnNullAllRows=True)])
def test_null_to_custom_fills_timestamp_and_timestamp_ntz(spark, columns):
    schema = StructType([StructField("id", IntegerType()), StructField("ts", TimestampType()),
                         StructField("ntz", TimestampNTZType())])
    value = datetime.datetime(2024, 1, 15, 10, 30)
    df = spark.createDataFrame([(1, value, value), (2, None, None)], schema)
    gem = DataCleansing()
    gem.props = v2_props(**columns)
    out = gem.applyPythonV2(spark, df)
    assert isinstance(out.schema["ts"].dataType, TimestampType)
    assert isinstance(out.schema["ntz"].dataType, TimestampNTZType)
    rows = {r["id"]: r for r in out.collect()}
    epoch = datetime.datetime(1970, 1, 1, 0, 0)
    assert (rows[1]["ts"], rows[1]["ntz"]) == (value, value)
    assert (rows[2]["ts"], rows[2]["ntz"]) == (epoch, epoch)
