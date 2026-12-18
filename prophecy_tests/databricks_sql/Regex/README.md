# Regex Macro Tests (Databricks SQL)

This directory contains dbt singular tests for the `Regex` macro (`macros/Regex.sql`) targeting the Databricks adapter.

## Test Files

1. **`test_tokenize_split_columns.sql`** - Tests tokenize `splitColumns` returns whole matches for patterns with and without a capturing group

## How These Tests Work

Each test uses compile-time assertions via `run_query` + `raise_compiler_error`:
1. Creates a temporary view with inline test data
2. Calls the `Regex` macro to generate SQL
3. Executes the macro SQL via `run_query` (as a top-level query)
4. Compares the result with the expected values and raises a compiler error on mismatch

**Tests pass when no compiler error is raised.**

## Running These Tests

### Prerequisites

- A Databricks workspace with a SQL warehouse or cluster
- Personal access token

### Local Testing

```bash
# From project root

# Step 1: Set Databricks credentials
export DATABRICKS_HOST="your-workspace.cloud.databricks.com"
export DATABRICKS_TOKEN="your-personal-access-token"
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/your-warehouse-id"

# Step 2: Copy test folders to tests/ directory
mkdir -p tests/databricks_sql
find prophecy_tests/databricks_sql -mindepth 1 -maxdepth 1 -type d ! -name "venv" \
  -exec cp -r {} tests/databricks_sql/ \;

# Step 3: Setup environment
cd prophecy_tests/databricks_sql
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Step 4: Run tests
dbt test --project-dir ../.. --profiles-dir .
```

### CI/CD (GitHub Actions)

Credentials can be provided in two ways:
1. **Manual run**: Fill in the credential fields in the "Run workflow" dialog
2. **Automated run**: Configure repo secrets (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, etc.)

## Status

Active - 1 test for Regex macro
