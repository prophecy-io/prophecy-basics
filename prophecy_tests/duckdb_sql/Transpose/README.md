# Transpose Macro Tests

dbt tests for the `Transpose` macro (`macros/Transpose.sql`). Each test returns rows only on a mismatch, so a passing test returns 0 rows.

1. **`test_basic_transpose.sql`** - rows x data columns, NULL kept as NULL, Name holds the column name
2. **`test_column_name_with_apostrophe.sql`** - a data column named `it's` yields Name `it's`

See `../CountRecords/README.md` for how to run these tests.
