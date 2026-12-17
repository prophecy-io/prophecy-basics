import pytest
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


@pytest.fixture(params=["true", "false"], ids=["ansi_on", "ansi_off"])
def ansi_mode(spark, request):
    previous = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", request.param)
    yield
    spark.conf.set("spark.sql.ansi.enabled", previous)


@pytest.fixture
def people(spark):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("middle", StringType(), True),
        StructField("city", StringType(), True),
    ])
    return spark.createDataFrame([(1, "", "PARIS"), (2, "", "PARIS"), (3, "", "TOKYO")], schema)


def scores(df):
    return sorted((r.record_id1, r.record_id2, r.similarity_score) for r in df.collect())


def test_two_empty_strings_score_100(spark, ansi_mode, people, create_gem):
    gem = create_gem(match_fields=[("middle", "custom"), ("city", "custom")], matchThresholdPercentage=0)

    result = gem.applyPython(spark, people)

    assert scores(result) == [("2", "1", 100.0), ("3", "1", 50.0), ("3", "2", 50.0)]


def test_empty_pairs_below_threshold_are_dropped(spark, ansi_mode, people, create_gem):
    gem = create_gem(match_fields=[("middle", "custom"), ("city", "custom")], matchThresholdPercentage=60)

    result = gem.applyPython(spark, people)

    assert scores(result) == [("2", "1", 100.0)]
