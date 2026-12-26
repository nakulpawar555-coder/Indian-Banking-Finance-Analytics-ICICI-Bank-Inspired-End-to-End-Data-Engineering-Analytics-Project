# Databricks notebook source
# ==================================================
# SILVER LAYER - BASIC DATA CLEANING
# ==================================================

from pyspark.sql import functions as F

bronze_schema = "banking360_catalog.bronze"

tables = [t for t in spark.catalog.listTables(bronze_schema) if t.tableType != "VIEW"]
assert len(tables) == 15, "Expected 15 Bronze tables"

cleaned_data = {}

# Step 1: Read each Bronze table

for table in tables:

    df = spark.table(f"{bronze_schema}.{table.name}")

    # Step 2: Remove exact duplicate records

    df = df.dropDuplicates()

    # Step 3: Remove extra spaces and handle blanks

    for column in df.columns:

        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                None
            ).otherwise(F.trim(F.col(column)))
        )

    # Step 4: Store the cleaned DataFrame

    cleaned_data[table.name] = df

    print(f"Cleaning prepared: {table.name}")

print("Basic cleaning prepared for all tables.")

# COMMAND ----------

# ==================================================
# SILVER LAYER - DATA TYPE MAPPING
# ==================================================

# Integer columns

integer_columns = {
    "credit_score",
    "credit_score_at_origination",
    "days_past_due",
    "tenure_months",
    "requested_tenure",
    "installment_number",
    "bounce_count",
    "claim_count",
    "policy_term_years",
    "premium_payment_term",
    "reward_points",
    "response_time_ms"
}

# High-precision decimal columns

precision_columns = {
    "interest_rate",
    "approved_interest_rate",
    "probability_of_default",
    "loss_given_default",
    "units_held",
    "average_purchase_nav",
    "current_nav",
    "sla_target_hours"
}

# Financial columns with specific names

financial_columns = {
    "annual_income",
    "monthly_expenses",
    "annual_salary",
    "credit_limit",
    "available_credit",
    "sum_insured",
    "sum_assured",
    "total_premium_paid",
    "existing_monthly_emi",
    "income_at_origination",
    "principal_due",
    "interest_due",
    "principal_paid",
    "interest_paid",
    "opening_principal",
    "closing_principal",
    "overdue_principal",
    "overdue_interest",
    "exposure_at_default"
}

# Prepare target data types for every column

type_mapping = []

for table_name, df in cleaned_data.items():

    for column in df.columns:

        if column.endswith("_datetime"):
            dtype = "TIMESTAMP"

        elif column.endswith("_date") or column == "customer_since":
            dtype = "DATE"

        elif column in integer_columns:
            dtype = "INT"

        elif column in precision_columns:
            dtype = "DECIMAL(20,6)"

        elif column in financial_columns or column.endswith(
            ("_amount", "_balance", "_fee", "_value", "_cost")
        ):
            dtype = "DECIMAL(20,2)"

        else:
            dtype = "STRING"

        type_mapping.append((table_name, column, dtype))


# ==================================================
# SILVER LAYER - SCHEMA CORRECTION AND VALIDATION
# ==================================================

# Step 1: Correct the remaining data types

corrections = {
    "date_of_birth": "DATE",
    "minimum_amount_due": "DECIMAL(20,2)",
    "total_amount_due": "DECIMAL(20,2)",
    "total_amount_paid": "DECIMAL(20,2)"
}

type_mapping = [
    (table, column, corrections.get(column, dtype))
    for table, column, dtype in type_mapping
]



# COMMAND ----------

# ============================================================
# Currency Formatting and Numeric Data Type Correction
# ============================================================

from pyspark.sql import functions as F


# Define affected tables and currency columns

currency_columns = {
    "accounts": "opening_balance",
    "credit_card_transactions": "transaction_amount",
    "credit_cards": "credit_limit",
    "customers": "annual_income",
    "employees": "annual_salary",
    "general_insurance": "premium_amount",
    "life_insurance": "premium_amount",
    "loan_applications": "requested_amount",
    "loan_repayments": "emi_due_amount",
    "loan_risk_history": "opening_principal",
    "loans": "disbursed_amount",
    "mutual_funds": "total_invested_amount",
    "transactions": "transaction_amount",
    "upi_transactions": "transaction_amount"
}


for table_name, column in currency_columns.items():
    df = cleaned_data[table_name]
    corrected = F.regexp_replace(F.trim(F.col(column)), r"(?i)^(INR|₹)\s*", "")
    cleaned_data[table_name] = df.withColumn(column, F.regexp_replace(corrected, ",", ""))


# COMMAND ----------

catalog = "banking360_catalog"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.quarantine")
for table_name, df in cleaned_data.items():
    invalid = F.lit(False)
    rejected = F.lit(None).cast("string")
    for table, column, dtype in type_mapping:
        if table != table_name or dtype not in ("DATE", "TIMESTAMP"):
            continue
        parsed = F.coalesce(F.expr(f"try_cast(`{column}` AS timestamp)"), F.expr(f"try_to_timestamp(`{column}`, 'dd/MM/yyyy HH:mm:ss')"), F.expr(f"try_to_timestamp(`{column}`, 'dd/MM/yyyy')"))
        bad = F.col(column).isNotNull() & parsed.isNull()
        invalid = invalid | bad
        rejected = F.when(bad, F.lit(column)).otherwise(rejected)
    rejects = df.filter(invalid).withColumn("rejection_reason", F.lit("Invalid date")).withColumn("rejected_column", rejected)
    rejects.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.quarantine.quarantine_{table_name}")
    cleaned_data[table_name] = df.filter(~invalid)


# COMMAND ----------

# ==================================================
# SILVER LAYER - FINAL DATA TYPE CONVERSION
# ==================================================

silver_data = cleaned_data.copy()

for table_name, column, dtype in type_mapping:

    df = silver_data[table_name]

    # Handle date and timestamp formats
    if dtype.lower() in ["date", "timestamp"]:

        converted = F.coalesce(
            F.expr(f"try_cast(`{column}` AS timestamp)"),
            F.expr(f"try_to_timestamp(`{column}`, 'dd/MM/yyyy HH:mm:ss')"),
            F.expr(f"try_to_timestamp(`{column}`, 'dd/MM/yyyy')")
        ).cast(dtype)

    else:

        # Convert numeric and other data types
        converted = F.expr(
            f"try_cast(`{column}` AS {dtype})"
        )

    silver_data[table_name] = df.withColumn(column, converted)

print("Final data type conversions prepared.")

print("Total Silver DataFrames:", len(silver_data))

# COMMAND ----------

# ============================================================
# Final Data Type Conversion Validation
# ============================================================

from pyspark.sql import functions as F

validation_results = []

for table_name, df in silver_data.items():

    source_df = cleaned_data[table_name]

    # Count NULL values before and after conversion

    before = source_df.agg(*[
        F.count(F.when(F.col(c).isNull(), 1)).alias(c)
        for c in source_df.columns
    ]).first()

    after = df.agg(*[
        F.count(F.when(F.col(c).isNull(), 1)).alias(c)
        for c in df.columns
    ]).first()

    # Identify unexpected NULL values

    for column in df.columns:

        new_nulls = after[column] - before[column]

        if new_nulls > 0:
            validation_results.append(
                (table_name, column, new_nulls)
            )



if validation_results:
    raise ValueError(f"Unexpected conversion nulls: {validation_results}")
print("Conversion validation passed")

# COMMAND ----------

# ============================================================
# SILVER LAYER - PRIMARY KEY VALIDATION
# ============================================================

from pyspark.sql import functions as F

validation_results = []

for table_name, df in silver_data.items():

    # Use the first column as the expected primary key
    primary_key = df.columns[0]

    # Calculate total records, unique IDs and missing IDs
    result = df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct(primary_key).alias("unique_ids"),
        F.count(
            F.when(
                F.col(primary_key).isNull() |
                (F.trim(F.col(primary_key).cast("string")) == ""),
                1
            )
        ).alias("missing_ids")
    ).first()

    duplicate_ids = (
        result["total_rows"]
        - result["unique_ids"]
        - result["missing_ids"]
    )

    validation_results.append((
        table_name,
        primary_key,
        result["total_rows"],
        duplicate_ids,
        result["missing_ids"]
    ))



assert all(r[3] == 0 and r[4] == 0 for r in validation_results), validation_results
print("Primary key validation passed")

# COMMAND ----------

# ============================================================
# SILVER LAYER - INVALID CUSTOMER ID QUARANTINE
# ============================================================

affected_tables = [name for name, df in silver_data.items() if name != "customers" and "customer_id" in df.columns]

valid_customers = silver_data["customers"].select("customer_id")

for table_name in affected_tables:

    df = silver_data[table_name]

    # Identify invalid customer references

    invalid_df = (
        df.filter(F.col("customer_id").isNotNull())
        .join(valid_customers, "customer_id", "left_anti")
    )

    # Save invalid records for auditing

    invalid_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"banking360_catalog.quarantine.quarantine_fk_{table_name}"
    )

    # Remove quarantined records from Silver DataFrames

    silver_data[table_name] = df.join(
        invalid_df.select(df.columns[0]),
        df.columns[0],
        "left_anti"
    )

    print(f"{table_name}: Quarantine completed")

print("Foreign key correction completed.")

# COMMAND ----------

# ============================================================
# SILVER LAYER - FOREIGN KEY VALIDATION
# ============================================================

from pyspark.sql import functions as F

relationships = {
    "customer_id": "customers",
    "account_id": "accounts",
    "branch_id": "branches",
    "loan_id": "loans",
    "card_id": "credit_cards",
    "application_id": "loan_applications"
}

validation_results = []

for table_name, df in silver_data.items():

    for column, parent_table in relationships.items():

        if column in df.columns and table_name != parent_table:

            parent_df = silver_data[parent_table].select(column)

            # Identify records without a matching parent ID

            invalid_rows = (
                df.filter(F.col(column).isNotNull())
                .join(parent_df, column, "left_anti")
            )

            validation_results.append((
                table_name,
                column,
                parent_table,
                invalid_rows.count()
            ))



assert all(r[3] == 0 for r in validation_results), validation_results
print("Foreign key validation passed")

# COMMAND ----------

from pyspark.sql import functions as F

catalog = "banking360_catalog"



business_rules = {
    "accounts": ("opening_balance", "opening_date"),
    "credit_card_transactions": (
        "transaction_amount", "transaction_datetime"
    ),
    "loan_repayments": ("emi_due_amount", "due_date"),
    "loan_risk_history": ("opening_principal", "snapshot_date"),
    "transactions": (
        "transaction_amount", "transaction_datetime"
    ),
    "upi_transactions": (
        "transaction_amount", "transaction_datetime"
    )
}

for table, (amount, date) in business_rules.items():

    df = silver_data[table]

    condition = (
        (F.col(amount) < 0) |
        F.col(amount).isNull() |
        F.col(date).isNull()
    )

    invalid = df.filter(condition)

    invalid.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(
            f"{catalog}.quarantine.quarantine_business_{table}"
        )

    silver_data[table] = df.filter(~condition)

    print(f"{table}: {invalid.count()} quarantined")

# COMMAND ----------

# ============================================================
# SILVER LAYER - SAVE CLEANED DELTA TABLES
# ============================================================

catalog_name = "banking360_catalog"
schema_name = "silver"

for table_name, df in silver_data.items():

    target_table = f"{catalog_name}.{schema_name}.{table_name}"

    # Save cleaned data as managed Delta tables

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(target_table)

    print(f"{table_name}: Saved successfully")

print("\nAll 15 Silver Delta tables created successfully.")

# COMMAND ----------

# ============================================================
# BRONZE AND SILVER - ROW COUNT RECONCILIATION
# ============================================================

catalog = "banking360_catalog"

reconciliation = []

for table_name in silver_data.keys():

    bronze_count = spark.table(
        f"{catalog}.bronze.{table_name}"
    ).count()

    silver_count = spark.table(
        f"{catalog}.silver.{table_name}"
    ).count()

    reconciliation.append((
        table_name,
        bronze_count,
        silver_count,
        bronze_count - silver_count
    ))


# Display reconciliation results

display(spark.createDataFrame(
    reconciliation,
    [
        "table_name",
        "bronze_rows",
        "silver_rows",
        "removed_rows"
    ]
))

# Display overall summary

print("Total Bronze rows:", sum(r[1] for r in reconciliation))
print("Total Silver rows:", sum(r[2] for r in reconciliation))
print("Total removed rows:", sum(r[3] for r in reconciliation))

# COMMAND ----------


catalog = "banking360_catalog"

for layer in ["bronze", "silver"]:
    tables = spark.catalog.listTables(f"{catalog}.{layer}")
    total = sum(
        spark.table(f"{catalog}.{layer}.{t.name}").count()
        for t in tables
    )
    print(f"{layer.upper()} total rows: {total:,}")
