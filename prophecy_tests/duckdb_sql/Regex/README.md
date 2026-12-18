# Regex Macro Tests

This directory contains dbt tests for the `Regex` macro (`macros/Regex.sql`).

## Test Files

1. **`test_backslash_class.sql`** - Match with `\d+` finds digits in `abc123`
2. **`test_word_boundary.sql`** - Match with `\bUSA\b` matches `in USA now` and not `USAB`

## How These Tests Work

Each test:
1. Creates inline test data using CTEs
2. Calls the `Regex` macro with the pattern written as a Jinja string literal (`'\\d+'` is the pattern `\d+`)
3. Returns rows only if the result differs from what is expected

**Tests pass when they return 0 rows** (meaning no discrepancies).

## Running These Tests

See `../CountRecords/README.md` and the parent README (`../README.md`) for setup.
