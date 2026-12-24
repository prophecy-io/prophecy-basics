from pyspark.sql.types import StructType, StructField, StringType


def make_df(spark, value):
    schema = StructType([StructField("name", StringType(), True)])
    return spark.createDataFrame([(value,)], schema)


def test_base64_in_place(spark, create_gem):
    gem = create_gem(column_names=["name"], enc_dec_method="base64")

    rows = gem.applyPython(spark, make_df(spark, "Hi")).collect()

    assert rows[0].name == "SGk="


def test_hex_in_place(spark, create_gem):
    gem = create_gem(column_names=["name"], enc_dec_method="hex")

    rows = gem.applyPython(spark, make_df(spark, "Hi")).collect()

    assert rows[0].name == "4869"


def test_hex_with_prefix_keeps_original_column(spark, create_gem):
    gem = create_gem(
        column_names=["name"],
        enc_dec_method="hex",
        new_column_add_method="prefix_suffix_substitute",
        prefix_suffix_option="Prefix",
        prefix_suffix_added="enc_",
    )

    rows = gem.applyPython(spark, make_df(spark, "Hi")).collect()

    assert rows[0].name == "Hi"
    assert rows[0].enc_name == "4869"
