# Regex Macro Tests (Databricks SQL)

This directory contains dbt singular tests for the `Regex` macro (`macros/Regex.sql`) targeting the Databricks adapter.

## Test Files

1. **`test_split_rows_token_position.sql`** - Tests `splitRows` numbers `token_position` per source row, even when rows share a value
2. **`test_save_all_remaining_text.sql`** - Tests `saveAllRemainingText` keeps the N-th token in the last column and returns NULL (no ANSI error) when there are fewer than N tokens

## How These Tests Work

Each test uses compile-time assertions via `run_query` + `raise_compiler_error`:
1. Creates a temporary view with inline test data
2. Calls the `Regex` macro to generate SQL
3. Executes the macro SQL via `run_query` and checks the result
4. Raises a compiler error if the result does not match

**Tests pass when no compiler error is raised.**

## Running These Tests

See the `FindDuplicates` README (`../FindDuplicates/README.md`) for prerequisites, local and CI setup.

## Status

Active - 2 tests for the Regex macro
