# Healthcare Data Engineering Pipeline on Azure

A batch pipeline that moves hospital data from Azure SQL Database to ADLS Gen2 and processes it through Bronze and Silver Delta tables in Azure Databricks. Built as a learning project by following course sessions. All data is synthetic.

## Problem

A hospital group keeps operational data in one Azure SQL database. Reporting is manual, calculation rules differ between teams, and data entry errors (negative claim amounts, discharge before admission) affect accuracy.

## Architecture

```mermaid
flowchart LR
    A[Azure SQL<br/>10 tables] -->|Azure Data Factory| B[ADLS Gen2<br/>Parquet per batch]
    B --> C[Bronze<br/>Delta]
    C --> D[Silver<br/>Delta]
    C -.rejected rows.-> Q[Quarantine]
    D -.planned.-> E[Gold views]
    E -.planned.-> F[Power BI]
```

## Status

| Part | State |
|---|---|
| Source schema and sample data | Included |
| Metadata-driven ADF ingestion (full and incremental) | Included |
| Bronze and Silver notebooks, quarantine | Included |
| Gold views, Power BI, alerts | Planned |

## How it works

1. `GetWindow` reads the high watermark (current UTC time).
2. `GetTables` reads the list of tables and load modes from `control_schema.source_config`. A table's first load is always full.
3. `CopyTables` copies each table to Parquet and records row counts.
4. `GetBatchDetails` and `LoadBronze` append the batch to Bronze with batch ID, source file and ingestion time.
5. `LoadSilver` trims and standardizes values, validates them, quarantines bad rows and merges good rows by business key.
6. `CommitBatch` moves the watermark only after the earlier steps succeed.

## Repository layout

```
sql/          source tables, sample data, control tables, stored procedures
adf/          linked service and pipeline JSON
databricks/   Bronze and Silver notebooks
docs/         problem statement and user stories
```

## Setup

1. Create an Azure SQL Database, ADLS Gen2 account (container `landing`), Data Factory and Databricks workspace.
2. Run the scripts in `sql/` in order.
3. In Data Factory, create linked services `ls_hc_sql` and `ls_hc_databricks`, and datasets `ds_hc_sql` (Azure SQL) and `ds_hc_parquet` (Parquet on ADLS with a `folder` parameter). Only `ls_hc_sql` is included here.
4. Import the notebooks into Databricks and store the storage key in a secret scope.
5. Create the pipeline from the JSON, replace every `<placeholder>`, then debug it.

## Known limitations

- Silver checks do not yet cover every rule in the user stories (for example, appointment time order, encounter type and foreign keys).
- Only the first failing validation category is recorded per rejected row.
- Gold layer and reporting are not built yet.

## Author

Nikita Vitthal Shinde - [github.com/nikkishinde27](https://github.com/nikkishinde27)
