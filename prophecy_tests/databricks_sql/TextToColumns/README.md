# TextToColumns Macro Tests (Databricks)

dbt tests for the `TextToColumns` macro (`macros/TextToColumns.sql`) on Databricks, through the
`default__` adapter.

## Test Files

1. **`test_split_columns_short_rows.sql`** - splitting into 3 columns on `,`
- rows with fewer tokens than columns get NULL in the missing columns instead of failing the
  query under ANSI mode (`INVALID_ARRAY_INDEX`)
- an empty string gives `''` then NULLs; a NULL value gives all NULLs
- all source rows are returned

## How These Tests Work

The test embeds the macro in a CTE, runs it, and compares the output with the expected values
(as text). A mismatch raises a compiler error.

**Tests pass when they return 0 rows** and raise no error.

## Running These Tests

Copy the test folders to `tests/` as described in `../README.md`, then run `dbt test`.

## Status

Not yet run against a live Databricks warehouse
