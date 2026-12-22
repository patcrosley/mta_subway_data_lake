# Gold Layer

[← Back to main README](../readme.md)

The Gold layer builds report tables from the Silver star schema, stored as Delta **managed tables** in the `mta_gold` schema. Each table answers one business question and is ready to query from a BI tool without further joins.

## Common patterns

- Each report joins one Silver fact table to the dimensions it needs, then aggregates with `groupBy`.
- **Window functions** add context to each row, such as totals, averages and percentage shares within a period.
- Every table is rebuilt in full on each run (**overwrite**).
- Columns use a report-specific prefix built from the report name's initials (e.g. `yil_` for *year incidents by line*). See [Naming Conventions](../readme.md#naming-conventions).
- Every notebook ends with `dbutils.notebook.exit("Success")` for Azure Data Factory.

## Notebooks

| Notebook | Input (`mta_silver.`) | Output (`mta_gold.`) | Business question | Grain | Metrics |
|---|---|---|---|---|---|
| [create_gold_schema](create_gold_schema.ipynb) | – | schema `mta_gold` | – | – | Creates the schema at `/mnt/mtasubwaydl/gold`. Runs first. |
| [gold_rpt_yr_incidents_by_line](gold_rpt_yr_incidents_by_line.ipynb) | `fct_major_incident`, `dim_line`, `dim_date` | `rpt_year_incidents_by_line` | Which lines have the most major incidents each year? | line × year | incidents per line; total incidents in the year; average incidents per line in the year |
| [gold_rpt_qtr_incidents_by_category](gold_rpt_qtr_incidents_by_category.ipynb) | `fct_major_incident`, `dim_inc_category`, `dim_date` | `rpt_qtr_incidents_by_category` | What causes most incidents, and how does that change by quarter? | category × quarter (`year_quarter`) | incidents per category; total in the quarter; category's % share of the quarter; difference in % share from the next-ranked category (`lead`) |
| [gold_rpt_incidents_by_month_of_year](gold_rpt_incidents_by_month_of_year.ipynb) | `fct_major_incident`, `dim_date` | `rpt_incidents_by_month_of_year` | Are incidents seasonal? | calendar month (all years combined) | incidents per month; average per month; overall total; month's % share of the total |
| [gold_rpt_wifi_connectivity_by_line](gold_rpt_wifi_connectivity_by_line.ipynb) | `fct_wifi_location`, `lkp_wifi_line`, `dim_line` | `rpt_wifi_connectivity_by_line` | Which lines have the best Wi-Fi and mobile coverage? | line | sum of station connectivity scores per line; average score per operator; average score across all lines |

## Run order

`create_gold_schema` runs first. The four report notebooks don't depend on each other and run **in parallel** (see `pl_gold_layer_transformation` in [orchestration](../orchestration/readme.md)). The Gold pipeline starts only after the whole Silver pipeline has finished.

## Previous layer

All inputs come from the [Silver layer](../silver/readme.md).
