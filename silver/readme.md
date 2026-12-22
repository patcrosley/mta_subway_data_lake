# Silver Layer

[← Back to main README](../readme.md)

The Silver layer cleans the Bronze data and models it into fact, dimension and lookup tables in the `mta_silver` schema, stored as Delta **managed tables**. The resulting star schema is shown in the [Silver data model](../readme.md#silver-data-model) diagram in the main README.

## Common patterns

- **Surrogate keys:** every table except `dim_date` gets an `_sk` column that is an MD5 hash of its business columns. `dim_date` uses the date itself as its key.
- **Load type:** fact tables are loaded with a Delta `MERGE` upsert (`merge_delta_data` in [utils/custom_functions](../utils/custom_functions.ipynb)). All other tables are overwritten in full. See [Load Strategy](../readme.md#load-strategy).
- **Cleaning:** `YES`/`Yes` flags become booleans, codes become readable labels, and duplicates on the surrogate key are dropped.
- Every notebook ends with `dbutils.notebook.exit("Success")` for Azure Data Factory.

## Notebooks

### Schema

| Notebook | Output | Purpose |
|---|---|---|
| [create_silver_schema](create_silver_schema.ipynb) | schema `mta_silver` | Creates the schema at `/mnt/mtasubwaydl/silver`. Runs first. |

### Dimensions

| Notebook | Input | Output (`mta_silver.`) | Load | Purpose and main transformations |
|---|---|---|---|---|
| [silver_dim_borough](silver_dim_borough.ipynb) | defined in the notebook | `dim_borough` | overwrite | The five NYC boroughs with code, name, county and ZIP range. `brh_sk = MD5(brh_nk)`. |
| [silver_dim_line](silver_dim_line.ipynb) | defined in the notebook | `dim_line` | overwrite | Subway lines (route), with name, operator, type and division. `lin_sk = MD5(lin_nk)`. |
| [silver_dim_date](silver_dim_date.ipynb) | generated | `dim_date` | overwrite | Calendar from 2000-01-01 to 2099-12-31 with year, quarter, month, month name, day of week, week of year, weekend and leap-year flags. Key `dte_sk` is the date. |
| [silver_dim_inc_category](silver_dim_inc_category.ipynb) | `mta_bronze.major_incident` | `dim_inc_category` | overwrite | Distinct incident categories. `ict_nk` is a row number, `ict_sk = MD5(category)`. |
| [silver_dim_entrance_exit](silver_dim_entrance_exit.ipynb) | `mta_bronze.entrance_exit` | `dim_entrance_exit` | overwrite | Casts `eex_complex_id` to integer, turns the entry/exit `YES` flags into booleans, and keeps location and type columns. `eex_sk = MD5(lat, long, entrance type)`. |
| [silver_dim_station](silver_dim_station.ipynb) | `mta_bronze.station`, `dim_borough`, `lkp_station` | `dim_station` | overwrite | Left-joins `dim_borough` to replace borough codes with names and `lkp_station` to replace abbreviated stop names with full names. Casts the ADA flags to boolean and renames `stn_id` to `stn_nk`. `stn_sk = MD5(gtfs stop id, station id)`. |

### Lookups

| Notebook | Input | Output (`mta_silver.`) | Load | Purpose and main transformations |
|---|---|---|---|---|
| [silver_lkp_station](silver_lkp_station.ipynb) | `mta_bronze.lkp_station` | `lkp_station` | overwrite | Copies the station-name dictionary (abbreviation → full name) to Silver unchanged. Used to clean names in `dim_station` and `fct_wifi_location`. |
| [silver_lkp_wifi_line](silver_lkp_wifi_line.ipynb) | `mta_bronze.wifi_location`, `dim_line` | `lkp_wifi_line` | overwrite | Bridge table between Wi-Fi locations and lines. Splits the `wfi_lines` string (e.g. `ACE`) into one row per line, then left-joins `dim_line`. Output: `wfi_sk`, `lin_sk`. |

### Facts

| Notebook | Input | Output (`mta_silver.`) | Load | Purpose and main transformations |
|---|---|---|---|---|
| [silver_fct_major_incident](silver_fct_major_incident.ipynb) | `mta_bronze.major_incident`, `dim_line`, `dim_inc_category` | `fct_major_incident` | **merge** on `inc_sk`, partitioned by `dte_sk` | Monthly count of major incidents (50+ trains delayed) per line and category. Inner-joins the line and category dimensions, casts the month to a date (`dte_sk`), maps day type `1` → `Weekday`, otherwise `Weekend`, and title-cases the division. `inc_sk = MD5(month, division, line, day type, category)`. |
| [silver_fct_wifi_location](silver_fct_wifi_location.ipynb) | `mta_bronze.wifi_location`, `dim_borough`, `lkp_station`, `dim_station` | `fct_wifi_location` | **merge** on `wfi_sk`, partitioned by `wfi_ingestion_date` | Wi-Fi and mobile carrier availability per station. Drops rows with no station, inner-joins borough (by name) and `lkp_station`, and left-joins `dim_station` on coordinates. Converts the Wi-Fi/AT&T/Sprint/T-Mobile/Verizon flags to booleans and adds `wfi_connectivity_score` (0–5, the number of true flags). `wfi_sk = MD5(station, complex, lines)`. |

> **Note:** the inner joins in the fact tables drop rows that have no matching dimension record, such as an incident on a line that is missing from `dim_line`.

## Run order

The notebooks depend on each other, so they run in this order (from `pl_silver_layer_transformation` in [orchestration](../orchestration/readme.md)):

```mermaid
flowchart LR
    S[create_silver_schema] --> BRH[dim_borough]
    S --> DTE[dim_date]
    S --> EEX[dim_entrance_exit]
    S --> ICT[dim_inc_category]
    S --> LIN[dim_line]
    S --> LKS[lkp_station]
    ICT --> INC[fct_major_incident]
    LIN --> INC
    LIN --> LWL[lkp_wifi_line]
    LKS --> STN[dim_station]
    BRH --> STN
    LKS --> WFI[fct_wifi_location]
    BRH --> WFI
    STN --> WFI
```

## Next layer

The Silver tables are read by the [Gold layer](../gold/readme.md).
