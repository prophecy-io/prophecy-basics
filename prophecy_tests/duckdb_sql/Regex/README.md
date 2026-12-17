# Regex Macro Tests

This directory contains dbt tests for the `Regex` macro (`macros/Regex.sql`).

## Test Files

1. **`test_split_rows_token_position.sql`** - Tests `splitRows` numbers `token_position` per source row, even when rows share a value
2. **`test_save_all_remaining_text.sql`** - Tests `saveAllRemainingText` keeps the N-th token in the last column and returns NULL when there are fewer than N tokens

## How These Tests Work

Each test:
1. Creates inline test data using CTEs
2. Calls the `Regex` macro as a CTE
3. Compares the result with the expected rows in both directions

**Tests pass when they return 0 rows** (meaning no discrepancies).

## Running These Tests

See the parent README (`../README.md`) for setup, and the `CountRecords` README for the copy-to-`tests/` step.

## Status

Active - 2 tests for the Regex macro
