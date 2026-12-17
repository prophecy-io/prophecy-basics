# Regex Macro Tests

This directory contains dbt tests for the `Regex` macro (`macros/Regex.sql`).

## Test Files

1. **`test_replace_all_matches.sql`** - Tests that replace mode replaces every match (case-sensitive, case-insensitive, copy unmatched text)

## How These Tests Work

Each test:
1. Creates inline test data using CTEs
2. Calls the `Regex` macro on that data
3. Returns rows only if actual ≠ expected

**Tests pass when they return 0 rows** (meaning no discrepancies).

## Running These Tests

**⚠️ IMPORTANT**: Before running tests locally, copy all test folders to `tests/` directory:

```bash
# From project root (excludes venv to avoid conflicts)
mkdir -p tests/duckdb_sql
find prophecy_tests/duckdb_sql -mindepth 1 -maxdepth 1 -type d ! -name "venv" -exec cp -r {} tests/duckdb_sql/ \;

# Then run tests
cd prophecy_tests/duckdb_sql
source venv/bin/activate
dbt test --project-dir ../.. --profiles-dir .
```

See parent README (`../README.md`) for full setup instructions.

## Status

Active - 1 test for Regex macro
