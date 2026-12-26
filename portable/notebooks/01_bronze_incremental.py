# Databricks notebook source
catalog = "banking360_catalog"

raw_path = (
    "abfss://raw@yourstorageaccount.dfs.core.windows.net/"
)

incremental_path = raw_path + "incremental/"

spark.sql(f"""
CREATE VOLUME IF NOT EXISTS
{catalog}.bronze.checkpoints
""")

checkpoint_path = (
    f"/Volumes/{catalog}/bronze/checkpoints/"
)

print("Checkpoint volume ready.")
print(checkpoint_path)

# COMMAND ----------

table_name = f"{catalog}.bronze.transactions"

transaction_schema = spark.table(table_name).schema

spark.table(table_name).printSchema()

# COMMAND ----------

display(
    spark.table(table_name).limit(5)
)

# COMMAND ----------

from pyspark.sql import functions as F

df = spark.table(table_name)

# Find highest valid transaction ID
display(
    df.filter(F.col("transaction_id").rlike(r"^T[0-9]+$"))
      .agg(F.max("transaction_id").alias("latest_transaction_id"))
)

# Get latest successful transaction for selected account
display(
    df.filter(
        (F.col("account_id") == "A0000000") &
        (F.col("customer_id") == "C0000000") &
        (F.col("transaction_status") == "Success")
    )
    .orderBy(
        F.expr("try_cast(transaction_datetime AS timestamp)")
        .desc_nulls_last()
    )
    .limit(1)
)

# COMMAND ----------

# Configure Auto Loader for incremental ingestion

source_path = incremental_path + "transactions/"

transaction_checkpoint = checkpoint_path + "transactions/"

incremental_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.schemaEvolutionMode", "none")
    .schema(transaction_schema)
    .load(source_path)
)

query = (
    incremental_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", transaction_checkpoint)
    .trigger(availableNow=True)
    .toTable(table_name)
)

query.awaitTermination()

print("Incremental ingestion completed.")

# COMMAND ----------

df = spark.table(table_name)

print("Total Bronze records:", df.count())

new_records = df.filter(
    F.col("transaction_id").between("T0200001", "T0200010")
)

print("New records:", new_records.count())
print("Unique new IDs:", new_records.select("transaction_id").distinct().count())

display(new_records.orderBy("transaction_id"))

# COMMAND ----------

datasets = [
    "accounts",
    "branches",
    "credit_card_transactions",
    "credit_cards",
    "customers",
    "employees",
    "general_insurance",
    "life_insurance",
    "loan_applications",
    "loan_repayments",
    "loan_risk_history",
    "loans",
    "mutual_funds",
    "transactions",
    "upi_transactions"
]

def ingest_incremental(dataset):

    target = f"{catalog}.bronze.{dataset}"
    source = f"{incremental_path}{dataset}/"
    checkpoint = f"{checkpoint_path}{dataset}/"

    schema = spark.table(target).schema

    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.schemaEvolutionMode", "none")
        .schema(schema)
        .load(source)
    )

    query = (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(target)
    )

    query.awaitTermination()

    print(f"{dataset}: Ingestion completed")

print(f"Reusable function ready for {len(datasets)} datasets.")

# COMMAND ----------

processed = []
skipped = []

for dataset in datasets:

    source = f"{incremental_path}{dataset}/"

    files = [
        f for f in dbutils.fs.ls(source)
        if f.name.lower().endswith(".csv")
    ]

    if not files:
        skipped.append(dataset)
        print(f"{dataset}: No CSV files")
        continue

    ingest_incremental(dataset)
    processed.append(dataset)

print("\n--- Ingestion Summary ---")
print("Datasets checked:", len(datasets))
print("Datasets processed:", len(processed))
print("Datasets skipped:", len(skipped))

# COMMAND ----------



# COMMAND ----------

catalog = "banking360_catalog"

tables = [
    ("bronze", "transactions"),
    ("silver", "transactions"),
    ("gold", "fact_transactions")
]

for schema, table in tables:
    df = spark.table(f"{catalog}.{schema}.{table}")

    total = df.count()
    unique = df.select("transaction_id").distinct().count()

    print(f"{schema.upper()}")
    print(f"Total records: {total}")
    print(f"Unique IDs: {unique}")
    print(f"Duplicate IDs: {total - unique}")
    print("-" * 35)

# COMMAND ----------

from pyspark.sql import functions as F

df = spark.table(
    "banking360_catalog.gold.fact_transactions"
)

df.filter(
    F.col("transaction_id").between("T0200001", "T0200020")
).agg(
    F.count("*").alias("total_records"),
    F.countDistinct("transaction_id").alias("unique_ids")
).show()

# COMMAND ----------

catalog = "banking360_catalog"

checks = {
    "loan_repayments": ["loan_id", "installment_number"],
    "loan_risk_history": ["loan_id", "snapshot_date"]
}

for table, keys in checks.items():
    df = spark.table(f"{catalog}.silver.{table}")

    duplicates = df.groupBy(*keys).count().filter("count > 1")

    print(f"{table}:")
    print(f"Duplicate business key groups: {duplicates.count()}")

# COMMAND ----------

from pyspark.sql import functions as F

for table, keys in checks.items():
    df = spark.table(f"{catalog}.silver.{table}")

    duplicates = df.groupBy(*keys).count().filter("count > 1")

    print(f"\n{table}")

    duplicates.agg(
        F.sum(F.col("count") - 1).alias("excess_rows")
    ).show()

    display(
        df.join(duplicates.select(*keys), keys, "inner")
          .orderBy(*keys)
          .limit(10)
    )

# COMMAND ----------

df = spark.table(f"{catalog}.silver.loan_repayments")

invalid = df.filter(
    (F.col("emi_due_amount") < 0) |
    F.col("emi_due_amount").isNull() |
    F.col("due_date").isNull()
)

print("Invalid repayment records:", invalid.count())

display(invalid)

# COMMAND ----------

df = spark.table(f"{catalog}.silver.loan_risk_history")

display(
    df.filter(
        F.col("snapshot_id").startswith("BAD") |
        F.col("snapshot_id").startswith("NA")
    )
)

# COMMAND ----------

rules = {
    "accounts": ("opening_balance", "opening_date"),
    "credit_card_transactions": ("transaction_amount", "transaction_datetime"),
    "transactions": ("transaction_amount", "transaction_datetime"),
    "upi_transactions": ("transaction_amount", "transaction_datetime")
}

for table, (amount, date) in rules.items():
    df = spark.table(f"{catalog}.silver.{table}")

    invalid = df.filter(
        (F.col(amount) < 0) |
        F.col(amount).isNull() |
        F.col(date).isNull()
    )

    print(f"{table}: {invalid.count()} invalid records")