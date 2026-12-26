# Databricks notebook source
# ============================================================
# GOLD LAYER - CREATE DIMENSION TABLES
# ============================================================

catalog = "banking360_catalog"

dimension_tables = {
    "customers": "dim_customer",
    "branches": "dim_branch",
    "employees": "dim_employee",
    "accounts": "dim_account",
    "credit_cards": "dim_credit_card"
}

for source_table, target_table in dimension_tables.items():

    df = spark.table(f"{catalog}.silver.{source_table}")

    # Exclude unnecessary personal contact information

    if source_table == "customers":
        df = df.drop("phone_number", "email_id")

    # Save Gold dimension table

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"{catalog}.gold.{target_table}")

    print(f"{target_table}: Created successfully")

print("\nAll 5 dimension tables created successfully.")

# COMMAND ----------

# ============================================================
# GOLD LAYER - CREATE DATE DIMENSION
# ============================================================

from pyspark.sql import functions as F

catalog = "banking360_catalog"

# Generate calendar dates

date_df = spark.sql("""
    SELECT EXPLODE(
        SEQUENCE(
            DATE '2000-01-01',
            DATE '2050-12-31',
            INTERVAL 1 DAY
        )
    ) AS date
""")

# Create calendar and financial year attributes

dim_date = (
    date_df
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("month_number", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day_of_month", F.dayofmonth("date"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .withColumn("week_of_year", F.weekofyear("date"))
    .withColumn(
        "financial_year",
        F.when(F.month("date") >= 4, F.year("date"))
        .otherwise(F.year("date") - 1)
    )
    .withColumn(
        "financial_quarter",
        (F.floor(F.pmod(F.month("date") - 4, 12) / 3) + 1).cast("int")
    )
)

# Save Gold date dimension

dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.dim_date")

print("dim_date: Created successfully")

# COMMAND ----------

# ============================================================
# GOLD LAYER - CREATE FACT TABLES
# ============================================================

from pyspark.sql import functions as F

catalog = "banking360_catalog"

fact_tables = {
    "loans": "fact_loans",
    "loan_applications": "fact_loan_applications",
    "loan_repayments": "fact_loan_repayments",
    "loan_risk_history": "fact_loan_risk_history",
    "transactions": "fact_transactions",
    "upi_transactions": "fact_upi_transactions",
    "credit_card_transactions": "fact_credit_card_transactions",
    "life_insurance": "fact_life_insurance",
    "general_insurance": "fact_general_insurance",
    "mutual_funds": "fact_mutual_funds"
}

# Load branch reference mappings

loan_branch = spark.table(
    f"{catalog}.silver.loans"
).select("loan_id", "branch_id")

account_branch = spark.table(
    f"{catalog}.silver.accounts"
).select("account_id", "branch_id")

card_branch = spark.table(
    f"{catalog}.silver.credit_cards"
).select("card_id", "branch_id")

customer_branch = spark.table(
    f"{catalog}.silver.customers"
).select("customer_id", "branch_id")


# Create Gold fact tables

for source_table, target_table in fact_tables.items():

    df = spark.table(f"{catalog}.silver.{source_table}")

    # Add branch references for reporting

    if source_table in ["loan_repayments", "loan_risk_history"]:
        df = df.join(loan_branch, "loan_id", "left")

    elif source_table in ["transactions", "upi_transactions"]:
        df = df.join(account_branch, "account_id", "left")

    elif source_table == "credit_card_transactions":
        df = df.join(card_branch, "card_id", "left")

    elif source_table == "mutual_funds":
        df = df.join(customer_branch, "customer_id", "left")

    # Create transaction date for date dimension relationships

    if "transaction_datetime" in df.columns:
        df = df.withColumn(
            "transaction_date",
            F.to_date("transaction_datetime")
        )

    if "application_datetime" in df.columns:
        df = df.withColumn(
            "application_date",
            F.to_date("application_datetime")
        )

    # Save Gold fact table

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"{catalog}.gold.{target_table}")

    print(f"{target_table}: Created successfully")

print("\nAll 10 fact tables created successfully.")

# COMMAND ----------

# ============================================================
# GOLD LAYER - FACT TABLE VALIDATION
# ============================================================

validation_results = []

for source_table, target_table in fact_tables.items():

    source_df = spark.table(f"{catalog}.silver.{source_table}")
    target_df = spark.table(f"{catalog}.gold.{target_table}")

    primary_key = source_df.columns[0]

    silver_count = source_df.count()

    # Combine Gold validation checks in one aggregation

    result = target_df.agg(
        F.count("*").alias("gold_rows"),
        F.countDistinct(primary_key).alias("unique_ids"),
        F.count(
            F.when(F.col("branch_id").isNull(), 1)
        ).alias("missing_branch_ids")
    ).first()

    gold_count = result["gold_rows"]

    validation_results.append((
        target_table,
        silver_count,
        gold_count,
        gold_count - silver_count,
        gold_count - result["unique_ids"],
        result["missing_branch_ids"]
    ))

display(spark.createDataFrame(
    validation_results,
    [
        "fact_table",
        "silver_rows",
        "gold_rows",
        "row_difference",
        "duplicate_or_missing_ids",
        "missing_branch_ids"
    ]
))

failures = [r for r in validation_results if any(r[i] != 0 for i in (3,4,5))]
if failures:
    raise RuntimeError(f"Gold fact validation failed: {failures}")


# COMMAND ----------

# ============================================================
# GOLD LAYER - LATEST LOAN RISK SNAPSHOT
# ============================================================

from pyspark.sql.window import Window
from pyspark.sql import functions as F

risk_df = spark.table(
    f"{catalog}.gold.fact_loan_risk_history"
)

# Identify the latest available snapshot for each loan

window_spec = Window.partitionBy("loan_id").orderBy(
    F.col("snapshot_date").desc_nulls_last(),
    F.col("snapshot_id").desc()
)

latest_risk = (
    risk_df
    .withColumn("row_num", F.row_number().over(window_spec))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# Save latest risk snapshot

latest_risk.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.fact_loan_risk_latest")

print("fact_loan_risk_latest: Created successfully")

# COMMAND ----------

# ============================================================
# GOLD LAYER - CUSTOMER 360 SUMMARY
# ============================================================

customers = spark.table(f"{catalog}.gold.dim_customer")

# Define customer-level product aggregations

product_metrics = {
    "dim_account": [
        F.count("*").alias("total_accounts"),
        F.sum("current_balance").alias("total_account_balance")
    ],
    "fact_loan_risk_latest": [
        F.count("*").alias("total_loans"),
        F.sum("closing_principal").alias("outstanding_loan_balance")
    ],
    "dim_credit_card": [
        F.count("*").alias("total_credit_cards"),
        F.sum("outstanding_balance").alias("credit_card_outstanding")
    ],
    "fact_life_insurance": [
        F.count("*").alias("life_insurance_policies")
    ],
    "fact_general_insurance": [
        F.count("*").alias("general_insurance_policies")
    ],
    "fact_mutual_funds": [
        F.count("*").alias("mutual_fund_investments"),
        F.sum("current_value").alias("mutual_fund_value")
    ]
}

customer_360 = customers
metric_columns = []

# Aggregate each product before joining

for table_name, metrics in product_metrics.items():

    product_summary = (
        spark.table(f"{catalog}.gold.{table_name}")
        .groupBy("customer_id")
        .agg(*metrics)
    )

    metric_columns.extend([
        c for c in product_summary.columns
        if c != "customer_id"
    ])

    customer_360 = customer_360.join(
        product_summary, "customer_id", "left"
    )

# Replace missing product metrics with zero

customer_360 = customer_360.fillna(0, subset=metric_columns)

# Count distinct product categories held by each customer

product_columns = [
    "total_accounts",
    "total_loans",
    "total_credit_cards",
    "life_insurance_policies",
    "general_insurance_policies",
    "mutual_fund_investments"
]

product_count = sum(
    F.when(F.col(c) > 0, 1).otherwise(0)
    for c in product_columns
)

customer_360 = customer_360.withColumn(
    "product_category_count", product_count
)


# ============================================================
# GOLD LAYER - CUSTOMER PRODUCT PENETRATION
# ============================================================

customer_360_final = customer_360.withColumn(
    "multi_product_flag",
    F.when(F.col("product_category_count") >= 2, 1)
    .otherwise(0)
)

customer_360_final = customer_360_final.withColumn(
    "product_holding_segment",
    F.when(F.col("product_category_count") == 0, "No Product")
    .when(F.col("product_category_count") == 1, "Single Product")
    .when(F.col("product_category_count") <= 3, "2-3 Products")
    .otherwise("4+ Products")
)

# Save complete Customer 360 table once

customer_360_final.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.agg_customer_360")

print("Customer 360 product metrics saved successfully.")

# COMMAND ----------

# Validate latest loan risk and customer summary
risk = spark.table(f"{catalog}.gold.fact_loan_risk_latest")
r = risk.agg(F.count("*").alias("rows"), F.countDistinct("loan_id").alias("ids"), F.count("snapshot_date").alias("dated")).first()
assert r.rows == r.ids == r.dated, "Invalid latest risk snapshot"
assert r.rows == spark.table(f"{catalog}.gold.fact_loans").count(), "Loan snapshot coverage mismatch"
c = spark.table(f"{catalog}.gold.agg_customer_360").agg(F.count("*").alias("rows"), F.countDistinct("customer_id").alias("ids")).first()
assert c.rows == c.ids == spark.table(f"{catalog}.gold.dim_customer").count(), "Customer 360 coverage mismatch"
print("Latest risk rows:", r.rows)
print("Customer 360 rows:", c.rows)
print("Gold transaction rows:", spark.table(f"{catalog}.gold.fact_transactions").count())
print("Gold production validation passed.")
