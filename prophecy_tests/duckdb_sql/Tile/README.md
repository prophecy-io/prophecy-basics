# Tile DuckDB tests

- test_manual_tile_precision.sql: manual cutoffs compare DOUBLE values exactly (no 32-bit float rounding)
- test_manual_tile_bigint.sql: manual cutoffs compare BIGINT values above 2^24 exactly
- test_manual_tile_large_cutoff.sql: a whole-number cutoff above 2^53 is compared exactly
