# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Run only after Azure SQL publishing succeeds. Use one concurrent pipeline run.
from datetime import datetime, timezone
from pyspark.sql import functions as F
names = "accounts branches credit_card_transactions credit_cards customers employees general_insurance life_insurance loan_applications loan_repayments loan_risk_history loans mutual_funds transactions upi_transactions".split()
catalog = "banking360_databricks_nakul"
stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")
parts = [f"SELECT '{n}' AS source_file_name, (SELECT COUNT(*) FROM {catalog}.bronze.{n}) AS source_row_count, (SELECT COUNT(*) FROM {catalog}.silver.{n}) AS accepted_row_count" for n in names]
rows = spark.sql(" UNION ALL ".join(parts)).collect()
assert len(rows)==15 and all(r.source_row_count>=r.accepted_row_count for r in rows)
df = spark.createDataFrame(rows).withColumn("run_stamp",F.lit(stamp))
# Exclusion reasons require pipeline-level logging. Unknowns must stay null.
for c in ("duplicate_count","quarantined_row_count","corrected_row_count"):
    df = df.withColumn(c,F.lit(None).cast("long"))
scope = "banking360-sql-secrets"
url = "jdbc:sqlserver://sql-banking360-nakul.database.windows.net:1433;databaseName=banking360_db_nakul;encrypt=true;trustServerCertificate=false;loginTimeout=60;"
opts = dict(url=url,driver="com.microsoft.sqlserver.jdbc.SQLServerDriver",user=dbutils.secrets.get(scope,"sql-username"),password=dbutils.secrets.get(scope,"sql-password"))
(df.write
    .format("sqlserver")
    .option("host", "sql-banking360-nakul.database.windows.net")
    .option("port", "1433")
    .option("database", "banking360_db_nakul")
    .option("user", dbutils.secrets.get(scope, "sql-username"))
    .option("password", dbutils.secrets.get(scope, "sql-password"))
    .option("dbtable", "dbo.pipeline_volume_audit")
    .mode("append")
    .save()
)
check=spark.read.format("jdbc").options(**opts).option("query",f"SELECT COUNT(*) AS n, COUNT(DISTINCT source_file_name) AS u FROM dbo.pipeline_volume_audit WHERE run_stamp='{stamp}'").load().first()
assert check.n==check.u==15
print(stamp, "Bronze",sum(r.source_row_count for r in rows),"Silver",sum(r.accepted_row_count for r in rows))
