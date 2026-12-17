# Tile Macro Tests

Tests for `macros/Tile.sql`. Each test returns rows only on failure.

- `test_equal_sum_basic.sql` - Equal Sum output on ordinary data (golden, pins tile layout)
- `test_equal_sum_keeps_null_group_rows.sql` - rows with a NULL group value are kept
- `test_equal_sum_keeps_null_measure_rows.sql` - rows with a NULL measure are kept
- `test_equal_sum_two_group_columns.sql` - two group-by columns render valid SQL
- `test_equal_sum_zero_total_group.sql` - a group totalling zero lands in tile 1 (exact rows)
- `test_equal_sum_leading_null_measure_own_tile.sql` - empty-measure rows sorted first stay in tile 1 (exact rows)
