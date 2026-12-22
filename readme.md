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

```mermaid
flowchart LR
    subgraph SRC["ADLS Gen2 · raw container"]
        R1[mta_subway_stations.csv]
        R2[mta_wi-fi_locations.csv]
        R3[station_abbreviation.csv]
        R4[mta_entrances_and_exits.json]
        R5[mta_major_incidents.xml]
    end

    subgraph BRZ["Bronze · mta_bronze<br/>external Delta tables"]
        B[station · wifi_location · lkp_station<br/>entrance_exit · major_incident]
    end

    subgraph SLV["Silver · mta_silver<br/>managed Delta tables"]
        F[fct_major_incident<br/>fct_wifi_location]
        D[dim_line · dim_station · dim_date<br/>dim_borough · dim_inc_category · dim_entrance_exit]
        L[lkp_station · lkp_wifi_line]
    end

    subgraph GLD["Gold · mta_gold<br/>managed Delta tables"]
        G[rpt_year_incidents_by_line<br/>rpt_qtr_incidents_by_category<br/>rpt_incidents_by_month_of_year<br/>rpt_wifi_connectivity_by_line]
    end

    SRC -- "ingest, flatten,<br/>enforce schema" --> BRZ
    BRZ -- "clean, MD5 keys,<br/>dimensional model" --> SLV
    SLV -- "aggregate,<br/>window functions" --> GLD
    GLD --> BI[(Reporting / BI)]

    ADF{{"Azure Data Factory<br/>pl_master → bronze → silver → gold"}} -.orchestrates.-> BRZ
    ADF -.-> SLV
    ADF -.-> GLD

    %% Layer colours: muted metal tones with dark text for readability
    style BRZ fill:#E3B98F,stroke:#8C5A2B,stroke-width:2px,color:#3B2410
    style SLV fill:#D9DDE2,stroke:#6E7781,stroke-width:2px,color:#24292F
    style GLD fill:#F2D675,stroke:#9A7B0A,stroke-width:2px,color:#3D3100

    classDef bronzeNode fill:#F5E1CC,stroke:#8C5A2B,color:#3B2410
    classDef silverNode fill:#F2F4F6,stroke:#6E7781,color:#24292F
    classDef goldNode fill:#FBF0C4,stroke:#9A7B0A,color:#3D3100
    class B bronzeNode
    class F,D,L silverNode
    class G goldNode
```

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

📄 **Notebook-level details (inputs, outputs, partitioning, run order): [bronze/readme.md](bronze/readme.md)**

### Silver Layer
- **Addition of MD5 surrogate keys** to ensure consistent and unique identification of records.
- **Removal of junk and unnecessary fields** to streamline the dataset and improve efficiency.
- **Application of schema modelling**: Three types of objects were created:
  - **Fact tables** for transactional data
  - **Dimension tables** for descriptive data
  - **Lookup tables** for dictionaries, translating dirty values into clean ones or providing additional metadata
- Application of **multiple data transformations** to further refine and standardise the data.
- Data stored in Delta **managed tables** within the mta_silver schema, providing full control over the dataset.

📄 **Notebook-level details (inputs, outputs, transformations, run order): [silver/readme.md](silver/readme.md)**

#### Silver data model

The Silver layer is modelled as two star schemas that share conformed dimensions. Solid lines are surrogate-key (`_sk`) relationships stored in the tables. Dotted lines are natural-key relationships, or lookups used only while a table is built. Dimension tables show their key and main columns only.

```mermaid
erDiagram
    dim_line ||--o{ fct_major_incident : "lin_sk"
    dim_inc_category ||--o{ fct_major_incident : "ict_sk"
    dim_date ||--o{ fct_major_incident : "dte_sk"

    dim_borough ||--o{ fct_wifi_location : "brh_sk"
    dim_station |o--o{ fct_wifi_location : "stn_sk"
    fct_wifi_location ||--o{ lkp_wifi_line : "wfi_sk"
    dim_line ||--o{ lkp_wifi_line : "lin_sk"

    dim_station |o..o{ dim_entrance_exit : "station id (natural key)"
    lkp_station ||..o{ dim_station : "cleans stop names (build-time)"
    dim_borough ||..o{ dim_station : "borough name (build-time)"

    fct_major_incident {
        string inc_sk PK "MD5(month, division, line, day type, category)"
        string lin_sk FK
        string ict_sk FK
        date dte_sk FK "first day of incident month"
        int inc_count "incidents delaying 50+ trains"
        timestamp inc_ingestion_date
        string inc_source
    }

    fct_wifi_location {
        string wfi_sk PK "MD5(station, complex, lines)"
        string brh_sk FK
        string stn_sk FK "nullable: matched on coordinates"
        boolean wfi_wifi_available
        boolean wfi_att
        boolean wfi_sprint
        boolean wfi_tmobile
        boolean wfi_verizon
        int wfi_connectivity_score "0-5: count of the flags above"
        timestamp wfi_ingestion_date
        string wfi_source
    }

    lkp_wifi_line {
        string wfi_sk FK "bridge: one row per station-line pair"
        string lin_sk FK
    }

    dim_line {
        string lin_sk PK
        string lin_nk "route letter or number"
        string lin_name
        string lin_operator
        string lin_type
        string lin_division
    }

    dim_inc_category {
        string ict_sk PK
        int ict_nk
        string ict_category
    }

    dim_date {
        date dte_sk PK "2000-01-01 to 2099-12-31"
        int dte_int "yyyyMMdd"
        int dte_year
        int dte_quarter
        int dte_month
        string dte_month_name
        int dte_is_weekend
    }

    dim_borough {
        string brh_sk PK
        string brh_nk
        string brh_name
        string brh_county
        string brh_zip_range
    }

    dim_station {
        string stn_sk PK "MD5(gtfs stop id, station id)"
        string stn_nk "MTA station id"
        string stn_gtfs_stop_id
        string stn_stop_name
        string stn_borough
        string stn_structure
        double stn_gtfs_latitude
        double stn_gtfs_longitude
        boolean stn_ada
    }

    dim_entrance_exit {
        string eex_sk PK "MD5(lat, long, entrance type)"
        string eex_station_id
        string eex_gtfs_stop_id
        string eex_entrance_type
        boolean eex_entry_allowed
        boolean eex_exit_allowed
    }

    lkp_station {
        string lks_abbr "abbreviated name in source data"
        string lks_name "clean station name"
    }
```

### Gold Layer
- **Creation of report tables**: Refined datasets are designed to provide the most valuable data for analysis.
- **Application of several data transformations**, e.g.:
  - **Aggregations** and **groupby** operations to summarise data.
  - **Window functions** for calculating additional metrics.
- **Data stored in Delta managed tables** within the mta_gold schema, ensuring full control and consistency.
- **Consumption-ready data**, optimized for fast querying and reporting by business users.

📄 **Notebook-level details (business questions, grain, metrics): [gold/readme.md](gold/readme.md)**

## Naming Conventions

All objects follow a consistent naming system, so a column's source table and role can be read from its name.

### Schemas and tables

| Element | Convention | Example |
|---|---|---|
| Schema | `mta_<layer>` | `mta_bronze`, `mta_silver`, `mta_gold` |
| Fact table | `fct_<subject>` | `mta_silver.fct_major_incident` |
| Dimension table | `dim_<entity>` | `mta_silver.dim_station` |
| Lookup / bridge table | `lkp_<entity>` | `mta_silver.lkp_wifi_line` |
| Report table | `rpt_<grain>_<measure>_by_<attribute>` | `mta_gold.rpt_qtr_incidents_by_category` |
| Notebook | `<layer>_<table name>` | `silver/silver_dim_line.ipynb` |

Bronze tables keep the plain source name (e.g. `mta_bronze.station`), because no modelling is applied in that layer.

### Columns

Every column starts with a three-letter **table prefix**. The prefix stays the same as the data moves from Bronze to Silver, so a column can be traced back to its source.

| Prefix | Table | Prefix | Table |
|---|---|---|---|
| `inc_` | major incident | `lin_` | line |
| `wfi_` | Wi-Fi location | `ict_` | incident category |
| `stn_` | station | `dte_` | date |
| `eex_` | entrance / exit | `brh_` | borough |
| `lks_` | station lookup | | |

Gold report tables get their own prefix from the initials of the report name:

| Prefix | Report table |
|---|---|
| `yil_` | `rpt_year_incidents_by_line` |
| `qic_` | `rpt_qtr_incidents_by_category` |
| `imy_` | `rpt_incidents_by_month_of_year` |
| `wcl_` | `rpt_wifi_connectivity_by_line` |

Suffixes give a column's role:

| Suffix | Meaning | Example |
|---|---|---|
| `_sk` | Surrogate key: an MD5 hash of the business columns (a date for `dim_date`) | `stn_sk` |
| `_nk` | Natural key: the identifier from the source system | `stn_nk` (MTA station ID) |
| `_ingestion_date` | Load timestamp added in Bronze | `inc_ingestion_date` |
| `_source` | Data source the row came from (`data.gov`) | `inc_source` |

A foreign key in a fact table keeps the dimension's prefix rather than the fact's. For example, `fct_major_incident.lin_sk` joins to `dim_line.lin_sk`, so join columns have the same name on both sides.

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

## Data Lineage

Each row below follows one Silver table from its source file to the Gold reports that use it. **Built from** lists the other Silver tables joined in while the table is built, which sets the order the notebooks must run in.

| Source file (ADLS `raw`) | Bronze table | Bronze load | Silver table | Silver load | Built from | Gold report(s) |
|---|---|---|---|---|---|---|
| `mta_major_incidents.xml` | `major_incident` | overwrite | `fct_major_incident` | **merge** on `inc_sk` | `dim_line`, `dim_inc_category` | `rpt_year_incidents_by_line`, `rpt_qtr_incidents_by_category`, `rpt_incidents_by_month_of_year` |
| `mta_major_incidents.xml` | `major_incident` | overwrite | `dim_inc_category` | overwrite | – | `rpt_qtr_incidents_by_category` |
| `mta_wi-fi_locations.csv` | `wifi_location` | overwrite | `fct_wifi_location` | **merge** on `wfi_sk` | `dim_borough`, `lkp_station`, `dim_station` | `rpt_wifi_connectivity_by_line` |
| `mta_wi-fi_locations.csv` | `wifi_location` | overwrite | `lkp_wifi_line` | overwrite | `dim_line` | `rpt_wifi_connectivity_by_line` |
| `mta_subway_stations.csv` | `station` | overwrite | `dim_station` | overwrite | `dim_borough`, `lkp_station` | – (used by `fct_wifi_location`) |
| `mta_entrances_and_exits.json` | `entrance_exit` | overwrite | `dim_entrance_exit` | overwrite | – | – |
| `station_abbreviation.csv` | `lkp_station` | overwrite | `lkp_station` | overwrite | – | – (used by `dim_station`, `fct_wifi_location`) |
| *defined in notebook* | – | – | `dim_line` | overwrite | – | `rpt_year_incidents_by_line`, `rpt_wifi_connectivity_by_line` |
| *defined in notebook* | – | – | `dim_borough` | overwrite | – | – (used by `dim_station`, `fct_wifi_location`) |
| *generated (2000–2099)* | – | – | `dim_date` | overwrite | – | `rpt_year_incidents_by_line`, `rpt_qtr_incidents_by_category`, `rpt_incidents_by_month_of_year` |

All four Gold report tables are rebuilt in full (**overwrite**) on every run:

| Gold report (`mta_gold`) | Reads from `mta_silver` | Load |
|---|---|---|
| `rpt_year_incidents_by_line` | `fct_major_incident`, `dim_line`, `dim_date` | overwrite |
| `rpt_qtr_incidents_by_category` | `fct_major_incident`, `dim_inc_category`, `dim_date` | overwrite |
| `rpt_incidents_by_month_of_year` | `fct_major_incident`, `dim_date` | overwrite |
| `rpt_wifi_connectivity_by_line` | `fct_wifi_location`, `lkp_wifi_line`, `dim_line` | overwrite |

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
- 📂 [bronze/](bronze/readme.md) - Raw data ingestion from sources like CSV, JSON, XML
- 📂 [silver/](silver/readme.md) - Data cleaning, deduplication, transformations, dimensional modelling
- 📂 [gold/](gold/readme.md) - Aggregated, analytics-ready tables
- 📂 [orchestration/](orchestration/readme.md) - ADF json configuration for the pipeline orchestration
- 📂 [utils/](utils/) - Reusable PySpark functions and helper scripts
- 📂 [raw_data/](raw_data/readme.md) - a copy of raw data stored in ADLS Gen2

## Project Limitations

Known gaps and what the next release would change:

| Limitation | Next release |
|---|---|
| DBFS mounts and the Hive metastore | **Unity Catalog**, with external locations and built-in lineage |
| Hard-coded paths and cluster ID; one environment | Pipeline parameters and separate dev/prod environments |
| Bronze is reloaded in full on every run | Incremental ingestion with **Auto Loader** or Change Data Feed |
| Static data snapshots (incidents cover 2015–2019 only) | Scheduled ingestion from the data.gov API |
| Dimensions keep no history (SCD Type 1) | **SCD Type 2** with `MERGE` |
| Small tables are over-partitioned; `fct_wifi_location` is partitioned by ingestion timestamp | Remove partitioning; use **liquid clustering** |
| Inner joins silently drop unmatched rows; no data quality checks | **DLT expectations**, a quarantine table and row-count checks |
| The `bronze_wifi_location` schema is never applied (`.option("schema")` is ignored) | Use `.schema(...)` |
| Wi-Fi locations are matched to stations on exact coordinates | Match on station ID or by distance |
| `dim_line` and `dim_borough` are hard-coded in notebooks | Versioned seed files |
| No tests or CI/CD | `pytest` tests and **Databricks Asset Bundles** with GitHub Actions |
| No retries, alerts or trigger in ADF; a shared all-purpose cluster | Retries, alerts, a schedule trigger and job clusters, or **Databricks Workflows** |
| No dashboard on the Gold tables | Databricks SQL or Power BI dashboard |