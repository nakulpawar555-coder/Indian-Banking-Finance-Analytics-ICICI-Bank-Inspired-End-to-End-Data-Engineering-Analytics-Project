-- Run in banking360_db after publishing finishes. Rates are fractions.
;WITH families AS (SELECT c.customer_id,COUNT(DISTINCT p.family) AS cnt FROM dbo.dim_customer c LEFT JOIN (SELECT customer_id,0 AS family FROM dbo.dim_account WHERE account_status IN ('Active','Defaulted') UNION ALL SELECT customer_id,1 AS family FROM dbo.dim_credit_card WHERE card_status IN ('Active','Defaulted') UNION ALL SELECT customer_id,2 AS family FROM dbo.fact_loans WHERE loan_status IN ('Active','Defaulted') UNION ALL SELECT customer_id,3 AS family FROM dbo.fact_life_insurance WHERE policy_status IN ('Active','Defaulted') UNION ALL SELECT customer_id,4 AS family FROM dbo.fact_general_insurance WHERE policy_status IN ('Active','Defaulted') UNION ALL SELECT customer_id,5 AS family FROM dbo.fact_mutual_funds WHERE investment_status IN ('Active','Defaulted')) p ON p.customer_id=c.customer_id GROUP BY c.customer_id)
SELECT 'Bank Attempts' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_transactions ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Successful Bank Value' AS metric, CAST((SELECT SUM(CASE WHEN transaction_status='Success' THEN transaction_amount ELSE 0 END) FROM dbo.fact_transactions ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'UPI Attempts' AS metric, CAST((SELECT SUM(CASE WHEN transaction_channel='UPI' THEN 1 ELSE 0 END) FROM dbo.fact_transactions ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'UPI Paid' AS metric, CAST((SELECT SUM(CASE WHEN transaction_channel='UPI' AND transaction_status='Success' THEN 1 ELSE 0 END) FROM dbo.fact_transactions ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'UPI Failures' AS metric, CAST((SELECT SUM(CASE WHEN transaction_channel='UPI' AND transaction_status='Failed' THEN 1 ELSE 0 END) FROM dbo.fact_transactions ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Card Purchases' AS metric, CAST((SELECT SUM(CASE WHEN transaction_status='Success' AND transaction_type='Purchase' THEN transaction_amount ELSE 0 END) FROM dbo.fact_credit_card_transactions ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Principal' AS metric, CAST((SELECT SUM(closing_principal) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT '91+ Principal' AS metric, CAST((SELECT SUM(CASE WHEN days_past_due>90 THEN closing_principal ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Open Loans' AS metric, CAST((SELECT SUM(CASE WHEN closing_principal>0 THEN 1 ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT '91+ Loans' AS metric, CAST((SELECT SUM(CASE WHEN closing_principal>0 AND days_past_due>90 THEN 1 ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Any Arrears' AS metric, CAST((SELECT SUM(CASE WHEN closing_principal>0 AND days_past_due>0 THEN 1 ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Modelled Provision' AS metric, CAST((SELECT SUM(provision_amount) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Flagged Defaults' AS metric, CAST((SELECT SUM(CASE WHEN closing_principal>0 AND default_flag=1 THEN 1 ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Snapshot Arrears' AS metric, CAST((SELECT SUM(overdue_principal)+SUM(overdue_interest) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Loans Issued' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loans ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Disbursed INR' AS metric, CAST((SELECT SUM(disbursed_amount) FROM dbo.fact_loans ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Secured Share' AS metric, CAST((SELECT AVG(CASE WHEN secured_flag=1 THEN 1.0000000000 ELSE 0.0000000000 END) FROM dbo.fact_loans ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Instalments Due' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loan_repayments ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Scheduled INR' AS metric, CAST((SELECT SUM(emi_due_amount) FROM dbo.fact_loan_repayments ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Paid INR' AS metric, CAST((SELECT SUM(total_amount_paid) FROM dbo.fact_loan_repayments ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Overdue EMIs' AS metric, CAST((SELECT SUM(overdue_amount) FROM dbo.fact_loan_repayments ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Recovered INR' AS metric, CAST((SELECT SUM(recovery_amount) FROM dbo.fact_loan_repayments ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'On Time Rate' AS metric, CAST((SELECT SUM(CASE WHEN days_past_due=0 AND repayment_status='Paid' THEN 1 ELSE 0 END)*1.0000000000/NULLIF(COUNT_BIG(*),0) FROM dbo.fact_loan_repayments ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Applications' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Pending Applications' AS metric, CAST((SELECT SUM(CASE WHEN application_status='Pending' THEN 1 ELSE 0 END) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Decided' AS metric, CAST((SELECT SUM(CASE WHEN application_status IN ('Approved','Rejected') THEN 1 ELSE 0 END) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rejections' AS metric, CAST((SELECT SUM(CASE WHEN application_status='Rejected' THEN 1 ELSE 0 END) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Decision Hours' AS metric, CAST((SELECT AVG(DATEDIFF_BIG(second,application_datetime,decision_datetime)/3600.0000000000) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Over 72 Hours' AS metric, CAST((SELECT SUM(CASE WHEN application_status IN ('Approved','Rejected') AND DATEDIFF_BIG(second,application_datetime,decision_datetime)>259200 THEN 1 ELSE 0 END) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Within 72 Hours' AS metric, CAST((SELECT SUM(CASE WHEN application_status IN ('Approved','Rejected') AND DATEDIFF_BIG(second,application_datetime,decision_datetime)<=259200 THEN 1 ELSE 0 END)*1.0000000000/NULLIF(SUM(CASE WHEN application_status IN ('Approved','Rejected') THEN 1 ELSE 0 END),0) FROM dbo.fact_loan_applications ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Customers' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_customer ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Branches' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_branch ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Accounts' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_account ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Cards' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_credit_card ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Fund Holdings' AS metric, CAST((SELECT SUM(CASE WHEN investment_status='Active' THEN 1 ELSE 0 END) FROM dbo.fact_mutual_funds ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Active Life Policies' AS metric, CAST((SELECT SUM(CASE WHEN policy_status='Active' THEN 1 ELSE 0 END) FROM dbo.fact_life_insurance ) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Multi Product Customers' AS metric, CAST((SELECT COUNT_BIG(*) FROM families WHERE cnt>=2) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Families Per Customer' AS metric, CAST((SELECT AVG(cnt*1.0000000000) FROM families) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Multi Product Rate' AS metric, CAST(CAST((SELECT COUNT_BIG(*) FROM families WHERE cnt>=2) AS float)/NULLIF((SELECT COUNT_BIG(*) FROM dbo.dim_customer ),0) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT '91+ Share' AS metric, CAST(CAST((SELECT SUM(CASE WHEN days_past_due>90 THEN closing_principal ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS float)/NULLIF((SELECT SUM(closing_principal) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)),0) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Mean Open Balance' AS metric, CAST(CAST((SELECT SUM(closing_principal) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)) AS float)/NULLIF((SELECT SUM(CASE WHEN closing_principal>0 THEN 1 ELSE 0 END) FROM dbo.fact_loan_risk_history WHERE snapshot_date=(SELECT MAX(snapshot_date) FROM dbo.fact_loan_risk_history)),0) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Amount Collected Rate' AS metric, CAST(CAST((SELECT SUM(total_amount_paid) FROM dbo.fact_loan_repayments ) AS float)/NULLIF((SELECT SUM(emi_due_amount) FROM dbo.fact_loan_repayments ),0) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'UPI Success' AS metric, CAST(CAST((SELECT SUM(CASE WHEN transaction_channel='UPI' AND transaction_status='Success' THEN 1 ELSE 0 END) FROM dbo.fact_transactions ) AS float)/NULLIF((SELECT SUM(CASE WHEN transaction_channel='UPI' THEN 1 ELSE 0 END) FROM dbo.fact_transactions ),0) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Approval Rate' AS metric, CAST(1.0-CAST((SELECT SUM(CASE WHEN application_status='Rejected' THEN 1 ELSE 0 END) FROM dbo.fact_loan_applications ) AS float)/NULLIF((SELECT SUM(CASE WHEN application_status IN ('Approved','Rejected') THEN 1 ELSE 0 END) FROM dbo.fact_loan_applications ),0) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows dim_account' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_account) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows dim_branch' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_branch) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_credit_card_transactions' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_credit_card_transactions) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows dim_credit_card' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_credit_card) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows dim_customer' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_customer) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows dim_employee' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_employee) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_general_insurance' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_general_insurance) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_life_insurance' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_life_insurance) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_loan_applications' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loan_applications) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_loan_repayments' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loan_repayments) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_loan_risk_history' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loan_risk_history) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_loans' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loans) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_mutual_funds' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_mutual_funds) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_transactions' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_transactions) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_upi_transactions' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_upi_transactions) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows agg_customer_360' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.agg_customer_360) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows fact_loan_risk_latest' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_loan_risk_latest) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Rows dim_date' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_date) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT '15 base tables' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.dim_account) + (SELECT COUNT_BIG(*) FROM dbo.dim_branch) + (SELECT COUNT_BIG(*) FROM dbo.fact_credit_card_transactions) + (SELECT COUNT_BIG(*) FROM dbo.dim_credit_card) + (SELECT COUNT_BIG(*) FROM dbo.dim_customer) + (SELECT COUNT_BIG(*) FROM dbo.dim_employee) + (SELECT COUNT_BIG(*) FROM dbo.fact_general_insurance) + (SELECT COUNT_BIG(*) FROM dbo.fact_life_insurance) + (SELECT COUNT_BIG(*) FROM dbo.fact_loan_applications) + (SELECT COUNT_BIG(*) FROM dbo.fact_loan_repayments) + (SELECT COUNT_BIG(*) FROM dbo.fact_loan_risk_history) + (SELECT COUNT_BIG(*) FROM dbo.fact_loans) + (SELECT COUNT_BIG(*) FROM dbo.fact_mutual_funds) + (SELECT COUNT_BIG(*) FROM dbo.fact_transactions) + (SELECT COUNT_BIG(*) FROM dbo.fact_upi_transactions) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Unique transactions' AS metric, CAST((SELECT COUNT_BIG(DISTINCT transaction_id) FROM dbo.fact_transactions) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Latest payment YYYYMMDD' AS metric, CAST((SELECT CONVERT(char(8),MAX(transaction_datetime),112) FROM dbo.fact_transactions) AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Batch 003 rows' AS metric, CAST((SELECT COUNT_BIG(*) FROM dbo.fact_transactions WHERE transaction_id BETWEEN 'T0200021' AND 'T0200030') AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Batch 003 unique IDs' AS metric, CAST((SELECT COUNT_BIG(DISTINCT transaction_id) FROM dbo.fact_transactions WHERE transaction_id BETWEEN 'T0200021' AND 'T0200030') AS decimal(32,10)) AS metric_value
UNION ALL
SELECT 'Batch 003 success INR' AS metric, CAST((SELECT COALESCE(SUM(transaction_amount),0) FROM dbo.fact_transactions WHERE transaction_id BETWEEN 'T0200021' AND 'T0200030' AND transaction_status='Success') AS decimal(32,10)) AS metric_value
ORDER BY metric;