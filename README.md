# Pharma-IER-Phase2-DAWH

Phase 2 – Inventory, Expiry & Replenishment Data Mart | Pharmaceutical Cold Supply Chain | Data Analytics and Warehousing – Fall 2026

**[Watch Phase 2 Demo Video](https://drive.google.com/file/d/1xxjcd-qLxKf66IdbodrR5g6EGyYVl_dU/view?usp=sharing)** · [Read the report](Report/Phase_2_IER_Report.pdf) · [View evidence](Evidence/) · [Download the Power BI project](PowerBI/IER_Phase2_BI_Revised.zip)

## Results

The January and February 2026 synthetic refreshes added 8,551 fact rows. Closing stock fell from approximately 874K to 707K packs while suggested reorder quantities rose from 105K to 177K packs.

| Cumulative rows | Manufacturing | Delivery | Inventory |
|---|---:|---:|---:|
| Baseline | 561 | 999 | 112,184 |
| January R1 | 567 | 1,011 | 116,641 |
| February R2 | 573 | 1,023 | 120,699 |

## Reproducing the demonstration

1. Use the existing Airflow 3.4 and PostgreSQL 16 environment with psycopg2. Create the ier_phase2 database and provide read access to sdi_phase1.mart.dim_medicine and sdi_phase1.mart.dim_location through the Phase 1 connection.
2. Copy [phase2_ier](dags/phase2_ier/) under the Airflow DAG directory. For this repository version, both baseline and refresh read the same phase2_ier/ier_data directory. Supply the four course CSV files listed in [ier_sources.json](dags/phase2_ier/ier_sources.json). Input files and runtime data are excluded.
3. Set IER_DB_PASSWORD privately on the worker. Configure IER_DB_HOST, IER_DB_PORT and IER_DB_USER as needed. The packaged scripts require the password from the environment. Allow the worker to write to phase2_ier/ier_batches.
4. On a fresh database run ier_phase2_etl once. Run ier_phase2_refresh with batch 1 and then batch 2. After each successful run check [Verification.sql](Verification.sql) in ier_phase2 and refresh the reporting tools. Preserve the batch folders for replay checks.
5. Import [Grafana dashboards](Grafana/) in order using a read-only PostgreSQL data source for ier_phase2. Choose a time range covering execution dates. The ingestion, storage and query panels measure different aspects of the pipeline.
6. Extract the Power BI ZIP and open the PBIP alongside its Report and SemanticModel folders. The connection uses 127.0.0.1 on port 5433. Enter credentials locally, select Home → Refresh and check Refresh Audit. See [Excel](Excel/) for warehouse and BI specifications.

## Demo

[IER Phase 2 Project.mp4](https://drive.google.com/file/d/1xxjcd-qLxKf66IdbodrR5g6EGyYVl_dU/view?usp=sharing) is hosted on Google Drive. The demonstration covers Airflow, the PostgreSQL audit, Grafana and Power BI. See [refresh evidence](Evidence/03_Refresh/) for both recorded batch results.
