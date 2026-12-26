# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

catalog = "banking360_catalog"


# COMMAND ----------

# ============================================================
# GOLD LAYER - LATEST LOAN RISK VALIDATION
# ============================================================

risk_latest = spark.table(
    f"{catalog}.gold.fact_loan_risk_latest"
)

risk_latest.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("loan_id").alias("unique_loans"),
    F.countDistinct("snapshot_date").alias("reporting_dates"),
    F.min("snapshot_date").alias("earliest_snapshot"),
    F.max("snapshot_date").alias("latest_snapshot"),
    F.sum("closing_principal").alias("outstanding_principal"),
    F.sum("overdue_principal").alias("overdue_principal"),
    F.sum("provision_amount").alias("total_provisions")
).show(truncate=False)

# COMMAND ----------

# ============================================================
# GOLD LAYER - EXECUTIVE BANKING KPIs
# ============================================================

executive_kpis = spark.sql(f"""
    SELECT
        (SELECT COUNT(*)
         FROM {catalog}.gold.dim_customer)
         AS total_customers,

        (SELECT COUNT(*)
         FROM {catalog}.gold.dim_branch)
         AS total_branches,

        (SELECT COUNT(*)
         FROM {catalog}.gold.dim_account)
         AS total_accounts,

        (SELECT SUM(current_balance)
         FROM {catalog}.gold.dim_account)
         AS total_account_balance,

        (SELECT SUM(disbursed_amount)
         FROM {catalog}.gold.fact_loans)
         AS total_loan_disbursement,

        (SELECT SUM(closing_principal)
         FROM {catalog}.gold.fact_loan_risk_latest)
         AS outstanding_loan_principal,

        (SELECT SUM(outstanding_balance)
         FROM {catalog}.gold.dim_credit_card)
         AS credit_card_outstanding,

        (SELECT SUM(current_value)
         FROM {catalog}.gold.fact_mutual_funds)
         AS mutual_fund_value,

        (SELECT SUM(premium_amount)
         FROM {catalog}.gold.fact_life_insurance)
         AS life_insurance_premium,

        (SELECT SUM(premium_amount)
         FROM {catalog}.gold.fact_general_insurance)
         AS general_insurance_premium
""")

display(executive_kpis)

# COMMAND ----------

# ============================================================
# GOLD LAYER - CREDIT RISK AND NPA KPIs
# ============================================================

risk_kpis = spark.sql(f"""
    SELECT
        COUNT(*) AS total_loans,

        SUM(CASE WHEN days_past_due > 90
            THEN 1 ELSE 0 END) AS loans_91_plus_dpd,

        SUM(closing_principal) AS outstanding_principal,

        SUM(CASE WHEN days_past_due > 90
            THEN closing_principal ELSE 0 END)
            AS principal_91_plus_dpd,

        ROUND(
            100.0 * SUM(CASE WHEN days_past_due > 90
                THEN closing_principal ELSE 0 END)
            / NULLIF(SUM(closing_principal), 0), 2
        ) AS dpd_based_npa_ratio_pct,

        SUM(overdue_principal) AS overdue_principal,

        SUM(provision_amount) AS total_provisions,

        ROUND(AVG(credit_score), 2) AS avg_credit_score

    FROM {catalog}.gold.fact_loan_risk_latest
""")

display(risk_kpis)

# COMMAND ----------

# ============================================================
# GOLD LAYER - REPAYMENT AND COLLECTION KPIs
# ============================================================

collection_kpis = spark.sql(f"""
    SELECT
        COUNT(*) AS total_due_installments,

        SUM(emi_due_amount) AS total_emi_due,

        SUM(total_amount_paid) AS total_amount_collected,

        SUM(overdue_amount) AS total_overdue_amount,

        SUM(principal_paid) AS principal_collected,

        SUM(interest_paid) AS interest_collected,

        SUM(recovery_amount) AS total_recovery,

        ROUND(
            100.0 * SUM(total_amount_paid)
            / NULLIF(SUM(emi_due_amount), 0), 2
        ) AS collection_ratio_pct

    FROM {catalog}.gold.fact_loan_repayments

    WHERE due_date <= (SELECT MAX(reporting_date) FROM {catalog}.gold.fact_loan_repayments)
""")

display(collection_kpis)

# COMMAND ----------

# ============================================================
# GOLD LAYER - LENDING OPERATIONS KPIs
# ============================================================

lending_kpis = spark.sql(f"""
    SELECT
        COUNT(*) AS total_applications,

        SUM(CASE WHEN UPPER(TRIM(application_status)) = 'APPROVED'
            THEN 1 ELSE 0 END) AS approved_applications,

        SUM(CASE WHEN UPPER(TRIM(application_status)) = 'REJECTED'
            THEN 1 ELSE 0 END) AS rejected_applications,

        ROUND(
            100.0 * SUM(
                CASE WHEN UPPER(TRIM(application_status)) = 'APPROVED'
                THEN 1 ELSE 0 END
            ) / NULLIF(COUNT(*), 0), 2
        ) AS approval_rate_pct,

        SUM(requested_amount) AS total_requested_amount,

        SUM(approved_amount) AS total_approved_amount,

        ROUND(
            AVG(
                TIMESTAMPDIFF(
                    SECOND, application_datetime, decision_datetime
                ) / 3600.0
            ), 2
        ) AS avg_decision_hours,

        SUM(processing_cost) AS total_processing_cost,

        SUM(acquisition_cost) AS total_acquisition_cost

    FROM {catalog}.gold.fact_loan_applications
""")

display(lending_kpis)

# COMMAND ----------

# ============================================================
# GOLD LAYER - DIGITAL PAYMENTS KPIs
# ============================================================

digital_kpis = spark.sql(f"""
    SELECT
        COUNT(*) AS total_upi_transactions,

        SUM(CASE WHEN UPPER(TRIM(transaction_status)) = 'SUCCESS'
            THEN 1 ELSE 0 END) AS successful_transactions,

        SUM(CASE WHEN UPPER(TRIM(transaction_status)) = 'FAILED'
            THEN 1 ELSE 0 END) AS failed_transactions,

        ROUND(
            100.0 * SUM(
                CASE WHEN UPPER(TRIM(transaction_status)) = 'SUCCESS'
                THEN 1 ELSE 0 END
            ) / NULLIF(COUNT(*), 0), 2
        ) AS success_rate_pct,

        SUM(CASE WHEN UPPER(TRIM(transaction_status)) = 'SUCCESS'
            THEN transaction_amount ELSE 0 END)
            AS successful_transaction_value,

        COUNT(DISTINCT customer_id) AS unique_upi_customers,

        ROUND(AVG(response_time_ms), 2) AS avg_response_time_ms,

        SUM(refund_amount) AS total_refund_amount

    FROM {catalog}.gold.fact_upi_transactions
""")

display(digital_kpis)