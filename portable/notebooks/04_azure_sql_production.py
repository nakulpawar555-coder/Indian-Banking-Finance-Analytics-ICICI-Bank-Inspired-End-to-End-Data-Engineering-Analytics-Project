# Databricks notebook source
# MAGIC %pip install mssql-python==1.20.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

catalog = "banking360_catalog"
schema = "gold"

host = "your-sql-server.database.windows.net"
database = "banking360_db"

scope = "banking360-sql-secrets"

username = dbutils.secrets.get(scope, "sql-username")
password = dbutils.secrets.get(scope, "sql-password")

print("Azure SQL configuration loaded successfully")

# COMMAND ----------

import mssql_python

def get_sql_connection():

    escaped_password = password.replace("}", "}}")

    connection_string = (
        f"Server={host},1433;"
        f"Database={database};"
        f"UID={username};"
        f"PWD={{{escaped_password}}};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
    )

    return mssql_python.connect(
        connection_string, timeout=60
    )

# COMMAND ----------

from uuid import uuid4

def refresh_table(table_name):

    source_df = spark.table(
        f"{catalog}.{schema}.{table_name}"
    )

    source_count = source_df.count()
    staging = f"stg_{table_name}_{uuid4().hex[:12]}"

    columns = ", ".join(
        "[" + c.replace("]", "]]") + "]"
        for c in source_df.columns
    )

    (
        source_df.write.format("sqlserver")
        .option("host", host)
        .option("port", "1433")
        .option("database", database)
        .option("dbtable", f"dbo.{staging}")
        .option("user", username)
        .option("password", password)
        .mode("append")
        .save()
    )

    conn = get_sql_connection()

    try:
        conn.autocommit = False
        cursor = conn.cursor()

        cursor.execute("SET XACT_ABORT ON")

        cursor.execute(
            f"SELECT COUNT_BIG(*) FROM dbo.[{staging}]"
        )

        staging_count = cursor.fetchone()[0]

        assert source_count == staging_count, \
            "Staging row count mismatch"

        cursor.execute(
            f"DELETE FROM dbo.[{table_name}]"
        )

        cursor.execute(f"""
            INSERT INTO dbo.[{table_name}] ({columns})
            SELECT {columns} FROM dbo.[{staging}]
        """)

        cursor.execute(
            f"SELECT COUNT_BIG(*) FROM dbo.[{table_name}]"
        )

        target_count = cursor.fetchone()[0]

        assert source_count == target_count, \
            "Target row count mismatch"

        cursor.execute(f"DROP TABLE dbo.[{staging}]")

        conn.commit()

        return (
            table_name,
            source_count,
            target_count,
            "Refreshed"
        )

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()

# COMMAND ----------

gold_tables = [
    "dim_branch",
    "dim_customer",
    "dim_employee",
    "dim_account",
    "dim_credit_card",
    "dim_date",
    "fact_credit_card_transactions",
    "fact_general_insurance",
    "fact_life_insurance",
    "fact_loan_applications",
    "fact_loan_repayments",
    "fact_loan_risk_history",
    "fact_loan_risk_latest",
    "fact_loans",
    "fact_mutual_funds",
    "fact_transactions",
    "fact_upi_transactions",
    "agg_customer_360"
]

refresh_results = []

for table_name in gold_tables:

    print(f"Refreshing: {table_name}")

    result = refresh_table(table_name)
    refresh_results.append(result)

    print(f"Validated: {result[2]} rows")

refresh_summary = spark.createDataFrame(
    refresh_results,
    ["table_name", "source_rows", "target_rows", "status"]
)

display(refresh_summary)

print(f"Successfully refreshed: {len(refresh_results)}/18 tables")

print(f"Total rows published: {sum(r[2] for r in refresh_results):,}")