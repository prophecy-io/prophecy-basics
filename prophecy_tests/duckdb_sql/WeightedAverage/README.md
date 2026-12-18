# WeightedAverage Macro Tests

This directory contains dbt tests for the `WeightedAverage` macro (`macros/WeightedAverage.sql`).

## Test Files

1. **`test_whole_table.sql`** - One row with sum(v * w) / sum(w) when no group columns are given
2. **`test_per_group.sql`** - One row per group, including a NULL group, and no extra rows
3. **`test_zero_total_weight.sql`** - A group whose weights sum to zero yields NULL
4. **`test_empty_input.sql`** - Empty input gives one NULL row ungrouped and no rows grouped
5. **`test_custom_output_name.sql`** - The output column keeps the requested name, including spaces

## How These Tests Work

Each test builds inline data in CTEs, calls the `WeightedAverage` macro inside a CTE and returns rows only on a mismatch.

**Tests pass when they return 0 rows.**

## Running These Tests

See the parent README (`../README.md`) for setup; the same steps apply as for `CountRecords`.
