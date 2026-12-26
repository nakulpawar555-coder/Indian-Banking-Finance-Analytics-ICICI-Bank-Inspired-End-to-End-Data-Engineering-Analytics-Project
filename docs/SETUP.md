# Banking360 hands-on lab

This guide adapts the private learning kit for a portable repository. Practice only on synthetic data in an isolated workspace and empty SQL database. Cloud compute and storage may incur charges.

## 1. Prepare the resources

1. Create an Azure resource group in your chosen region, a StorageV2 account with hierarchical namespace, and a private container named raw. Obtain data/synthetic-banking-raw.zip from the downloadable Banking360 repository ZIP (the large archive is not committed here), then extract it and upload the 15 raw CSVs directly to the container root. Keep the batches folder off the storage account for now.
2. Create a Unity Catalog-enabled Azure Databricks workspace with compatible serverless compute and an Azure Databricks access connector. Grant the managed identity Storage Blob Data Contributor on the lab container. In Catalog > External Data, create a managed identity storage credential with the connector resource ID, then an external location at the raw container URL. Validate read and write access. Use a managed catalog with separate managed storage. Give the lab job identity access to read and write the external files, create schemas, tables and volumes and use the catalog, schemas and checkpoint volume.
3. Create an empty Azure SQL Database and logical server. Restrict network access to authorized clients and job compute. Test the SQL connection from both locations. Use a lab writer that can create staging tables, read, insert, delete and drop its staging tables. Use a separate reader for Power BI.
4. Replace the placeholder catalog banking360_catalog, storage account yourstorageaccount, SQL host your-sql-server.database.windows.net and database banking360_db throughout the relevant scripts, job YAML and Power Query sources. Set your workspace host in databricks.yml and replace the invalid alert email in resources/banking360.job.yml. The target named prod comes from the export. Point it only at a new lab workspace. Do not bind to an existing production job.

## 2. Connect the repository and set secrets

Create a private repository. Commit the edited notebooks, resources and databricks.yml. The portable copy of the bundle and notebooks is under portable/. Copy it to a separate lab checkout before configuring and deploying; never deploy over the existing job. The supplied data is synthetic; keep real data, credentials and generated state out of Git. In Databricks link the Git provider, create a Git folder and clone that repository. Open a web terminal with the Databricks CLI configured for the intended workspace. Use the shell commands below. Enter secret values only when prompted. Skip creation if your scope exists.

```sh
databricks secrets create-scope banking360-sql-secrets
databricks secrets put-secret banking360-sql-secrets sql-username
databricks secrets put-secret banking360-sql-secrets sql-password
databricks secrets list-secrets banking360-sql-secrets
```

## 3. Establish the first snapshot

1. Import setup/setup.py as a Databricks source notebook. It creates schemas, incremental subfolders and initial Bronze tables. Verify all 15 CSV files were read. This helper and first_sql_load.py were added for this lab.
2. Run 02_silver_production.py, 03_gold_production.py and 03_gold_kpi_validation.py in order, from their first cells. Check the 15 Silver tables and 18 Gold tables. Inspect KPI output manually. The KPI notebook displays results without enforcing business thresholds. The incremental Bronze notebook contains diagnostics referencing existing Silver and Gold tables, which is why the initial build comes first.
3. Run setup/first_sql_load.py once against the empty SQL database. It stops on existing targets. If partially completed, inspect the existing tables before attempting recovery. Run 04_azure_sql_production.py from the top to install mssql-python and initialize the connection. It deletes and replaces each target inside a separate transaction. Check 18 successful results. Then run 05_volume_audit.py and check 15 audit rows for the latest stamp.
4. The diagrams are historical references. The exported publishing code uses the Spark sqlserver writer and mssql-python for transactional SQL. The audit reads back with JDBC. The audit is separate from the 18 Gold tables. The code checks counts, which cannot guarantee row-by-row equality.

## 4. Deploy and test

The exported job YAML referenced five .ipynb paths. This copy uses the exported .py files. This package uses manual bundle deployment. In a terminal at the bundle root run these commands individually.

```sh
pwd
ls -la
databricks bundle validate -t prod
databricks bundle deploy -t prod
```

Resolve any validation warnings, especially trigger syntax for your CLI version, before deploying. Confirm the actual active file-arrival trigger in Jobs and Pipelines. If the deployed job has no trigger, configure File arrival on the incremental/ directory with 120 seconds after the last change and a 900-second minimum interval. Confirm six tasks in sequence and one concurrent run. Avoid duplicate active jobs watching the same folder.

Upload data/batches/transactions_batch_001.csv to raw/incremental/transactions/ once. Inspect Runs and verify all six tasks before uploading 002. Each batch has ten synthetic transactions. Reuse checkpoints. A new filename can cause a second ingestion. If using the original environment, check for existing batches before any upload. The transaction stream appears twice in the exported Bronze notebook with a shared checkpoint. Keep these operations sequential. Its early diagnostic output can show the previous Silver and Gold snapshot.

## 5. Verify the report

Open powerbi/Banking360.pbip in Desktop. Review each query under Transform data > Advanced Editor and update the SQL source if necessary. Preserve column aliases and types. Review each native SQL statement before approving it. Apply changes, refresh and clear slicers. Check Model view for 12 tables and 22 relationships. The 103 measures include four reporting measures. Inspect Digital payments with the full bank attempts value, since 200K hides small changes.

Run checks/Azure_SQL_check.sql in the SQL database and checks/Power_BI_check.dax in DAX Query View after Desktop refresh. Save both results with headers, plain numbers and UTF-8 encoding. From checks run:

```sh
python compare.py sql.csv powerbi.tsv > differences.csv
```

Before 003 expect 200,020 bank attempts, 789,024 Bronze and 788,620 Silver. Check IDs T0200021 through T0200030 are absent and A0000000 belongs to C0000000 with latest balance 116704. If 003 is already present, inspect run history instead of uploading again. Expected after 003 are 200,030 unique transactions, INR 1,421,410,271 successful value, 789,034 Bronze and 788,630 Silver. Confirm ten distinct batch IDs and INR 100,000 additional successful value. UPI and loan metrics should stay unchanged. These are acceptance targets. The actual Batch 003 outcome remains unverified.

Power BI Desktop uses manual Import refresh. Service publishing and automatic Service refresh are deferred. Stop idle compute after practice. This kit was checked offline for Python syntax and task file paths. Cloud deployment, permissions, runtime compatibility and Desktop rendering require verification in your environment.
