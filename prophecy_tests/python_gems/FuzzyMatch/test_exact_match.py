"""Tests for the exact match type in FuzzyMatch gem."""


def test_exact_scores_equal_values_100_and_different_values_0(spark, create_gem):
    df = spark.createDataFrame([(1, "ABC"), (2, "ABC"), (3, "CBA")], ["id", "code"])

    gem = create_gem(match_fields=[("code", "exact")])

    result = gem.applyPython(spark, df)
    scores = {(r.record_id1, r.record_id2): r.similarity_score for r in result.collect()}

    assert scores == {("2", "1"): 100.0, ("3", "1"): 0.0, ("3", "2"): 0.0}
