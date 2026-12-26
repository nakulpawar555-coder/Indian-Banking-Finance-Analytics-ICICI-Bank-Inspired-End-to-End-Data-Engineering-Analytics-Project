# Validation and incremental acceptance test

## Evidence as of 26 December 2026

The supplied SQL/DAX baseline outputs matched the shared metrics; no live query was executed during packaging. All 18 Gold table counts were shown to match after refresh. The standalone volume audit returned 15 datasets. Its duplicate, quarantine and correction fields were NULL, so no current breakdown can be verified.

| Measure | Original CSV snapshot | Reported pre-003 baseline | Expected after 003 (not verified) |
|---|---:|---:|---:|
| Raw / Bronze rows | 789,004 | 789,024 | 789,034 |
| Clean / Silver rows | 788,600 | 788,620 | 788,630 |
| Bank attempts | 200,000 | 200,020 | 200,030 |
| Unique transaction IDs | 200,000 | 200,020 | 200,030 |
| Batch 003 rows | 0 | 0 | 10 |
| Successful bank value (INR) | — | 1,421,310,271 | 1,421,410,271 |

The batch file has ten distinct successful NEFT transactions of INR 10,000 each. The change is gross successful transaction value, not net cash inflow; credits and debits alternate. Loan and UPI metrics should remain unchanged.

## Acceptance procedure

- Record the baseline via [SQL check](../checks/Azure_SQL_check.sql) and [DAX check](../checks/Power_BI_check.dax) after an Import refresh.
- Check that batch IDs T0200021–T0200030 are absent and that the test account/customer and opening balance are valid. If already present, inspect job history rather than re-uploading.
- Upload [batch 003](../data/batches/transactions_batch_003.csv) once into the transactions incremental folder, and check the active file-arrival job. A manual run may be used for debugging, but does not prove file-arrival automation.
- Inspect each of the six tasks, including SQL publication and volume audit, for success. Save the run ID and stage timestamps.
- Re-run SQL verification: 10 distinct new IDs, 200,030 transactions and INR 100,000 additional successful value.
- Open Power BI Desktop, Refresh, clear filters, and run the DAX check. Use exact counts, not the rounded 200K tile, and check December 2026 is included in the payment-date filter.
- Export query outputs as UTF-8 with headers; run [compare.py](../checks/compare.py) with SQL and DAX result files. Investigate differences rather than changing numbers manually.
- Save evidence in a private location; redact any infrastructure identifiers before sharing.

## Remaining checks

- Six-task execution after adding the audit task, and actual Batch 003 arrival-to-report result.
- Audit reconciliation by reason, not just total counts; actual row-level integrity beyond count checks.
- Retry behavior on partial SQL publication; per-table transactions do not guarantee a globally atomic refresh.
- Dynamic dates, slicers, visual bindings and rendering in Desktop after configuration changes.
- Power BI Service automatic refresh is deferred. No automated CI/CD claim is made.
