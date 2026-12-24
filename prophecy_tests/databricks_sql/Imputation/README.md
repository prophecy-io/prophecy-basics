# Imputation Macro Tests (Databricks)

dbt tests for the `Imputation` macro (`macros/Imputation.sql`) on Databricks, through the
`default__` adapter.

## Test Files

1. **`test_mode_ignores_nulls.sql`** - replacing a sentinel value (`-1`) with a computed value
- mode: NULL outnumbers every real value, yet `-1` becomes the most frequent non-null value
- average: `-1` becomes the average of the non-null, non-sentinel values

## How These Tests Work

Each case embeds the macro in a CTE, as Prophecy-generated models do, and compares the full
output and its row count with the expected rows.

**Tests pass when they return 0 rows**.

## Running These Tests

Copy the test folders to `tests/` and run `dbt test`, as described in the parent README
(`../README.md`).

## Status

⚠️ Not yet run against a live Databricks warehouse
