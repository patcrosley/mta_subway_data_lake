# Bronze Layer

[← Back to main README](../readme.md)

The Bronze layer ingests the raw source files from the ADLS Gen2 `raw` container into Delta tables in the `mta_bronze` schema. Transformations are kept to a minimum: just enough to make every source queryable in the same way, whatever its format.

## What every Bronze notebook does

1. Reads one source file from `/mnt/mtasubwaydl/raw/`.
2. Flattens nested formats (JSON, XML) into a flat table, like the CSV sources.
3. Renames source columns to the project's naming convention (three-letter table prefix, e.g. `stn_`). See [Naming Conventions](../readme.md#naming-conventions).
4. Adds the metadata columns `<prefix>_ingestion_date` (using `add_ingestion_date` from [utils/custom_functions](../utils/custom_functions.ipynb)) and `<prefix>_source` (`data.gov`).
5. Writes Delta files to `/mnt/mtasubwaydl/bronze/<table>` in **overwrite** mode, then registers them as an **external table** `mta_bronze.<table>` if it doesn't exist yet.
6. Ends with `dbutils.notebook.exit("Success")`, which Azure Data Factory reads as the activity result.

## Notebooks

| Notebook | Input (`raw/`) | Output (`mta_bronze.`) | Partitioned by | Purpose and format-specific steps |
|---|---|---|---|---|
| [create_bronze_schema](create_bronze_schema.ipynb) | – | schema `mta_bronze` | – | Creates the schema at `/mnt/mtasubwaydl/bronze`. Runs first. |
| [bronze_station](bronze_station.ipynb) | `mta_subway_stations.csv` | `station` | `stn_borough` | Reads the CSV with an explicit `StructType` schema and renames the columns. |
| [bronze_wifi_location](bronze_wifi_location.ipynb) | `mta_wi-fi_locations.csv` | `wifi_location` | `wfi_borough` | Reads the CSV and renames the columns. |
| [bronze_lkp_station](bronze_lkp_station.ipynb) | `station_abbreviation.csv` | `lkp_station` | – | Reads the dictionary of abbreviated station names and keeps `abbreviation` → `lks_abbr` and `name` → `lks_name`. |
| [bronze_entrance_exit](bronze_entrance_exit.ipynb) | `mta_entrances_and_exits.json` | `entrance_exit` | `eex_borough` | Socrata-style JSON: explodes the `data` array, takes the column names from `meta.view.columns.name`, drops the JSON metadata columns (`sid`, `id`, `position`, `created_*`, `updated_*`, `meta`) and renames the rest. |
| [bronze_major_incident](bronze_major_incident.ipynb) | `mta_major_incidents.xml` | `major_incident` | `inc_month` | Reads the XML with `rowTag = row`, explodes the nested `row` elements, selects and renames the six fields, and casts `inc_day_type` and `inc_count` to integer. |

## Run order

`create_bronze_schema` runs first. After it, the five ingestion notebooks don't depend on each other and run **in parallel** (see `pl_bronze_layer_ingestion` in [orchestration](../orchestration/readme.md)).

## Next layer

The Bronze tables are read by the [Silver layer](../silver/readme.md).
