# Deploying to Databricks

You need a workspace with Unity Catalog, serverless compute, and the `samples.tpch` tables.

1. Create the catalog and schemas:

   ```sql
   CREATE CATALOG IF NOT EXISTS retail;
   CREATE SCHEMA IF NOT EXISTS retail.bronze COMMENT 'Raw rows, only added';
   CREATE SCHEMA IF NOT EXISTS retail.silver COMMENT 'Clean rows';
   CREATE SCHEMA IF NOT EXISTS retail.gold COMMENT 'Business tables';
   ```

2. Add this repository to your workspace as a Git folder.
3. Create three pipelines. For each one, set the default catalog to `retail`:

   | Pipeline | File | Default schema |
   |---|---|---|
   | `bronze_pipeline` | `pipelines/bronze.py` | `bronze` |
   | `silver_pipeline` | `pipelines/silver.py` | `silver` |
   | `gold_pipeline` | `pipelines/gold.py` | `gold` |

4. Create a job with three pipeline tasks. Silver depends on bronze, and gold depends on silver.
5. Run the job. Then check that `retail.default` is empty. A table there means that a pipeline has the wrong default schema.

If you ran an older version, its gold tables are streaming tables. Drop the three tables in `retail.gold` before you run this version, because Databricks does not change a table's type in place. The next run builds them again.
