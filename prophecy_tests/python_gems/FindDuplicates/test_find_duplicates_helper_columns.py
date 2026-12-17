"""FindDuplicates must not touch input columns that share a name with its helper columns."""

from types import SimpleNamespace

from FindDuplicates import FindDuplicates


def run_gem(spark, df, **props):
    gem = FindDuplicates()
    defaults = dict(
        generationMethod="selectedCols",
        groupByColumnNames=["id"],
        orderByColumns=[],
        column_group_rownum_condition="equal_to",
        grouped_count_rownum=1,
        lower_limit=0,
        upper_limit=0,
    )
    gem.props = SimpleNamespace(**{**defaults, **props})
    return gem.applyPython(spark, df)


def test_unique_keeps_input_column_named_temp_row_number(spark):
    df = spark.createDataFrame([(1, 7), (1, 8), (2, 9)], ["id", "temp_row_number"])

    result = run_gem(spark, df, output_type="unique")

    assert result.columns == ["id", "temp_row_number"]
    assert result.count() == 2
    assert sorted(r.temp_row_number for r in result.collect()) in ([7, 9], [8, 9])


def test_custom_group_count_keeps_input_column_named_temp_row_count(spark):
    df = spark.createDataFrame([(1, 10), (1, 20), (2, 30)], ["id", "temp_row_count"])

    result = run_gem(
        spark,
        df,
        output_type="custom_group_count",
        column_group_rownum_condition="greater_than",
    )

    assert result.columns == ["id", "temp_row_count"]
    assert sorted(r.temp_row_count for r in result.collect()) == [10, 20]


def test_custom_row_number_keeps_input_column_named_temp_row_num(spark):
    df = spark.createDataFrame([(1, 5), (1, 6), (2, 7)], ["id", "temp_row_num"])

    result = run_gem(spark, df, output_type="custom_row_number")

    assert result.columns == ["id", "temp_row_num"]
    assert result.count() == 2
