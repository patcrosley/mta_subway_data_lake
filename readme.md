# MTA Subway Data Lake
#### Implementation of an example data lake with NYC public transport data using Azure Databricks

## Introduction

This project is an example data lake implementation for NYC Subway data from data.gov using Databricks and a multi-layered medallion architecture. It leverages multiple data engineering tools to process, clean, and transform raw transit data into meaningful insights.

The pipeline follows a medallion architecture:

- **Bronze Layer**: Stores raw, unprocessed data.
- **Silver Layer**: Cleans and transforms data for structured querying.
- **Gold Layer**: Optimized for analytics and reporting.

This project integrates Git version control for managing Databricks notebooks and ensuring good practices of collaborative development.

### Technologies used

- **Azure Databricks** (Cloud-based big data processing)
- **Azure Data Lake Storage Gen2** (Data storage)
- **Azure Data Factory** (Orchestration)
- **Apache Spark** (Distributed data processing engine)
- **Python and PySpark** (Python API for Spark)
- **Spark SQL** (Limited usage for data lake objects management)
- **Delta Lake** (ACID-compliant data lake storage)
- **Git and Github** (Version control for Databricks notebooks)

## Data Architecture

This project follows the **Medallion Architecture**, structuring data into three layers: **Bronze** (raw ingestion with minimalistic transformations), **Silver** (cleansed data with dimensional modelling), and **Gold** (analytics-ready aggregated data for reporting and other consumption). Each layer progressively refines the data for better usability and performance.

### Bronze Layer
- **Ingestion from ADLS Gen2**: Supports multiple formats (CSV, JSON, XML).
- **Minimal transformations**:
  - **CSV**: Applied schema definitions and column aliasing for consistency:
  - **JSON & XML**: Flattened and exploded to align structure with CSV for better queryability in Spark SQL.
- **Metadata fields**: Added Ingestion Date and Source to track data lineage.
- **No dimensional modelling**: Data remains in its original structure, without Star/Snowflake schema compliance.
- **Schema enforcement** to prevent unwanted changes.
- **Storage in Delta format** (external tables, mta_bronze schema).

### Silver Layer
- **Addition of MD5 surrogate keys** to ensure consistent and unique identification of records.
- **Removal of junk and unnecessary fields** to streamline the dataset and improve efficiency.
- **Application of schema modelling**: Three types of objects were created:
  - **Fact tables** for transactional data
  - **Dimension tables** for descriptive data
  - **Lookup tables** for dictionaries, translating dirty values into clean ones or providing additional metadata
- Application of **multiple data transformations** to further refine and standardise the data.
- Data stored in Delta **managed tables** within the mta_silver schema, providing full control over the dataset.

### Gold Layer
- **Creation of report tables**: Refined datasets are designed to provide the most valuable data for analysis.
- **Application of several data transformations**, e.g.:
  - **Aggregations** and **groupby** operations to summarise data.
  - **Window functions** for calculating additional metrics.
- **Data stored in Delta managed tables** within the mta_gold schema, ensuring full control and consistency.
- **Consumption-ready data**, optimized for fast querying and reporting by business users.

## Load Strategy

The data loading process follows best practices to ensure efficiency and accuracy across different table types:

**Incremental load (Delta MERGE upsert)** for Silver fact tables:

- On the first run, the table is created with a full write, partitioned by a date column.
- On later runs, incoming data is merged into the existing table with a Delta Lake `MERGE`, using the reusable `merge_delta_data` function in `utils/custom_functions`:
  - Records whose MD5 surrogate key already exists in the target are **updated**.
  - Records with a new surrogate key are **inserted**.
- Because the match is on a deterministic hash of the business columns, re-running the pipeline is idempotent: it does not create duplicate rows.
- Dynamic partition pruning is enabled to limit the amount of data scanned during the merge.

| Table | Merge key | Partition column |
|---|---|---|
| `mta_silver.fct_major_incident` | `inc_sk` | `dte_sk` |
| `mta_silver.fct_wifi_location` | `wfi_sk` | `wfi_ingestion_date` |

**Truncate-load (full overwrite)** for all other tables:
- Silver dimension and lookup tables are completely replaced with a fresh dataset on each run.
- This guarantees up-to-date reference data. History is not kept: slowly changing dimensions are treated as SCD Type 1 (SCD Type 2 is a planned improvement).
- Bronze tables are also overwritten on each run from the current source files, and Gold report tables are rebuilt in full from Silver.

## Orchestration

Data workflows are orchestrated using **Azure Data Factory** (ADF) to automate and manage data movement across the Medallion architecture. ADF handles:
- **Ingestion**: Fetching raw data from ADLS Gen2 into the Bronze layer.
- **Transformation Execution**: Triggering Databricks notebooks to process data into Silver and Gold layers.
- **Load Management**:
  - Incremental loading for fact tables.
  - Truncate-load for dimension and lookup tables.
- **Scheduling & Monitoring**: Automating pipeline execution and tracking data flow.

ADF ensures **efficient, scalable, and automated** data processing across the entire pipeline.

## Project Structure
- 📂 bronze/ → Raw data ingestion from sources like CSV, JSON, XML
- 📂 silver/ → Data cleaning, deduplication, transformations, dimensional modelling
- 📂 gold/ → Aggregated, analytics-ready tables
- 📂 orchestration/ → ADF json configuration for the pipeline orchestration
- 📂 utils/ → Reusable PySpark functions and helper scripts
- 📂 raw_data/ → a copy of raw data stored in ADLS Gen2
