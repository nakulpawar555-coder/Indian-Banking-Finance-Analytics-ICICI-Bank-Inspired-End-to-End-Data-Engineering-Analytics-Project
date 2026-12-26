# Banking360 | End-to-End Analytics

**Azure · Databricks · PySpark · Azure SQL Database · Power BI**

An independent, synthetic retail banking and credit-risk analytics portfolio by **Nakul Pawar**. The project combines cloud data engineering, incremental ingestion, data quality, dimensional modeling and business intelligence in a reproducible end-to-end workflow.

![Banking360 end-to-end analytics illustration](docs/architecture/04-end-to-end.png)

> The four original portfolio illustrations are retained unchanged. They are conceptual presentation assets; the implementation details, technical diagrams and status notes below take precedence. This is not an ICICI Bank system or an affiliated project. All banking data is synthetic.

## Project at a glance

| 15 source datasets | 789,024 Bronze rows | 788,620 Silver rows | 18 Gold tables |
| :---: | :---: | :---: | :---: |
| 10,000 customers | 100 branches | 200,020 bank transactions | 10 Power BI pages |

These are the last reported baseline after batches 001 and 002, before Batch 003 verification. Bronze minus Silver is 404 rows; the current audit does not independently classify all exclusions into duplicates and quarantine.

## 1. Cloud foundation

![Microsoft Azure foundation](docs/architecture/01-azure-foundation.png)

- **Azure Data Lake Storage Gen2:** initial CSV files and incremental delivery folders.
- **Azure Databricks:** Unity Catalog, managed Delta tables, serverless processing and checkpoint volume.
- **Azure SQL Database:** relational serving layer for Power BI; not a Databricks SQL warehouse.
- **Security:** managed identity/storage access, restricted network access, secret scope for SQL credentials.

Direct Power BI connectivity to the Databricks SQL warehouse encountered an ingress/network restriction. The implemented alternative uses Azure SQL Database. Infrastructure names shown in the illustrations are illustrative; portable configuration in this repository uses placeholders.

## 2. Data engineering

![Databricks data engineering illustration](docs/architecture/02-databricks-engineering.png)

```mermaid
flowchart TD
    A[ADLS Gen2: CSV and incremental files] --> B[Bronze: Auto Loader]
    B --> C[Silver: cleansing and validation]
    C --> D[Gold: dimensional and fact tables]
    D --> E[KPI validation notebook]
    E --> F[Azure SQL publishing]
    F --> G[Volume audit]
    F --> H[Power BI Desktop: Import refresh]
```

The six Databricks job tasks run sequentially:

| Task | Responsibility |
|---|---|
| `bronze_ingestion` | Incremental ingestion with checkpoints and target schema |
| `silver_transformation` | Cleaning, deduplication and validation |
| `gold_transformation` | Business-ready dimensions, facts and customer aggregates |
| `kpi_validation` | Display and inspect business metrics |
| `azure_sql_publishing` | Publish Gold data to Azure SQL using the Spark SQL Server connector and transactional staging |
| `volume_audit` | Reconcile source and accepted row volumes; publish audit data |

The configured file-arrival trigger watches `raw/incremental/`, with a 120-second wait after the last change and a 900-second minimum interval between triggers. These are scheduling settings, not a guaranteed completion time. One concurrent run is configured. Delta tables are managed through Unity Catalog; they are not simply three external storage folders. The publisher replaces each target in a separate transaction, not one atomic transaction across all 18 tables. KPI display is not an automated business-threshold test.

See the [actual architecture](docs/diagrams/01_cloud_architecture.png), [six-task workflow](docs/diagrams/02_etl_workflow.png) and [source ER model](docs/diagrams/03_source_er_model.png). Editable SVG files are also included in [technical diagrams](docs/diagrams/).

## 3. Power BI analytics

![Power BI analytics illustration](docs/architecture/03-power-bi-analytics.png)

The latest reviewed PBIP preserves 10 report pages, 12 semantic tables, 22 model relationships and 103 DAX measures (99 original plus four reporting measures). It uses an Import model with SQL queries that preserve the existing report's column aliases and relationships.

| Business area | Report |
|---|---|
| Executive performance | [Overview](docs/report-previews/executive-overview.png) |
| Customer product ownership | [Customer 360](docs/report-previews/customer-360.png) |
| Loan portfolio and exposure | [Loan portfolio](docs/report-previews/loan-portfolio.png) |
| Delinquency and provision | [Credit risk](docs/report-previews/credit-risk.png) |
| EMI collections | [Repayments](docs/report-previews/repayments.png) |
| Application decisions | [Lending operations](docs/report-previews/lending-operations.png) |
| Banking and UPI activity | [Digital payments](docs/report-previews/digital-payments.png) |
| Business priorities | [Executive summary](docs/report-previews/executive-summary.png) |

![Executive overview design preview](docs/report-previews/executive-overview.png)

![Digital payments design preview](docs/report-previews/digital-payments.png)

*Previews are from the earlier report PDF and showcase the design, not a new live refresh. The PBIP is the maintained artifact. Some artwork and historical report text can show earlier counts, branding or reporting dates.*

[Power BI model diagram](docs/diagrams/04_power_bi_semantic_model.png) · [Editable semantic model diagram](docs/diagrams/04_power_bi_semantic_model.svg) · [PBIP project](powerbi/Banking360.pbip)

## Dataset volumes

| Dataset | Baseline Silver rows |
|---|---:|
| Accounts | 15,000 |
| Branches | 100 |
| Credit card transactions | 100,000 |
| Credit cards | 7,500 |
| Customers | 10,000 |
| Employees | 1,000 |
| General insurance | 3,000 |
| Life insurance | 4,000 |
| Loan applications | 8,000 |
| Loan repayments | 150,000 |
| Loan risk history | 180,000 |
| Loans | 5,000 |
| Mutual funds | 5,000 |
| Bank transactions | 200,020 |
| UPI transactions | 100,000 |
| **Total** | **788,620** |

Original CSV snapshot: 789,004 raw rows and 788,600 cleaned rows. The subsequent two ten-row transaction batches increased both totals by 20. Gold includes derived and aggregate tables, so its total is not directly comparable to Bronze or Silver. UPI attempts are a bank-transaction subset, not an additional bank-transaction count.

[Original counts by source](data/source-row-counts.csv) · [Baseline and verification procedure](docs/VALIDATION.md)

## KPI reconciliation

The supplied Azure SQL and Power BI DAX results agree at the displayed precision for the shared baseline KPIs. INR values below are rounded for presentation; use the validation queries for exact results.

| Metric | Verified baseline |
|---|---:|
| Outstanding loan principal | ₹257.32 Cr |
| Loans issued / open | 5,000 / 3,750 |
| Principal 91+ days late | ₹18.71 Cr |
| 91+ principal share / loans | 7.27% / 285 |
| Overdue EMIs | ₹2.82 Cr |
| Modelled provision | ₹12.64 Cr |
| Instalments due | 150,000 |
| Paid on time / amount collected | 61.48% / 98.48% |
| Applications / pending | 8,000 / 300 |
| Approval rate (decided applications) | 64.94% |
| Mean decision time | 49.88 hours |
| Multi-product customers | 95.78% |
| Active life policies / fund holdings | 3,574 / 4,600 |
| Bank attempts / successful value | 200,020 / ₹142.13 Cr |
| UPI attempts / failures / success | 100,000 / 4,114 / 95.89% |
| Card purchases | ₹30.05 Cr |

Reconciliation is based on user-supplied query outputs, not a new live connection. Figures may change as further batches are processed.

## Implementation status

| Component | Status |
|---|---|
| Azure resources, Unity Catalog, Delta layers | Implemented |
| Incremental batches 001 and 002 | Baseline results reported |
| Gold-to-Azure SQL publishing | 18 table counts reconciled |
| Power BI Desktop SQL-backed report | Connected; baseline KPI comparison reported |
| Volume audit | Individual audit result reported |
| Six-task workflow and Batch 003 | Configured; complete run and end-to-end change still to verify |
| Power BI Service automatic refresh | Deferred; Desktop requires manual refresh |
| GitHub CI/CD | Out of scope for this release; automated deployment unresolved |

The current project uses manual bundle deployment and Databricks file-arrival automation. It does not claim automated code deployment or a fully automated Power BI Service refresh.

## Repository layout

| Path | Contents |
|---|---|
| [notebooks/](notebooks/) | Six existing Databricks job notebooks (preserved) |
| [portable/](portable/) | Sanitized notebook exports and lab bundle configuration |
| [resources/](resources/) | Databricks job YAML |
| [databricks.yml](databricks.yml) | Portable bundle configuration |
| [setup/](setup/) | Learning-kit bootstrap and first SQL load |
| [checks/](checks/) | SQL, DAX and Python KPI comparison |
| [data/](data/) | Test batches and row-count manifest; full synthetic CSV archive is in the downloadable repository ZIP |
| [powerbi/](powerbi/) | Report and semantic model source |
| [docs/architecture/](docs/architecture/) | Four unchanged original illustrations |
| [docs/diagrams/](docs/diagrams/) | Verified diagrams in PNG/SVG and relationship inventories |
| [docs/report-previews/](docs/report-previews/) | Historical report design previews |

## Reproduce the project

1. Follow [Setup and deployment](docs/SETUP.md) in a dedicated lab environment.
2. Run the initial snapshot, configure file arrival and connect Power BI Desktop.
3. Follow the [validation and Batch 003 acceptance checklist](docs/VALIDATION.md).
4. Review [repository update and security notes](docs/GITHUB-UPDATE.md) before using the package in an existing private repository.

The live notebooks and job YAML are preserved unchanged. The portable/ copies retain their transformation logic with infrastructure placeholders; configure those separately before executing. The full synthetic CSV archive is supplied in the downloadable repository ZIP rather than this GitHub copy. Cloud runtime and Desktop rendering of this distribution have not been re-tested.

---

**Author:** Nakul Pawar | Data Analytics & Data Engineering Portfolio

Independent educational simulation. No affiliation with or endorsement by any bank, Microsoft or Databricks. No real customer or production banking data is intended for use.
