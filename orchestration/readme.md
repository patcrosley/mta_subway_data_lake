# Orchestration

[← Back to main README](../readme.md)

The pipeline runs on **Azure Data Factory (ADF)**. This folder contains the ADF resources exported as JSON, so the whole orchestration is version-controlled with the notebooks it runs.

| Folder | Contents |
|---|---|
| [pipeline/](pipeline/) | One master pipeline and one pipeline per medallion layer |
| [linkedService/](linkedService/) | The connection from ADF to the Azure Databricks workspace |

## How it works

The pipelines are organised in two levels:

- **`pl_master`** is the entry point. It runs the three layer pipelines one after another.
- **Each layer pipeline** runs that layer's notebooks as *Databricks Notebook* activities. Notebooks that don't depend on each other run in parallel, and the rest wait for the notebooks they need.

```mermaid
flowchart LR
    M([pl_master]) --> B[pl_bronze_layer_ingestion]
    B -- on success --> S[pl_silver_layer_transformation]
    S -- on success --> G[pl_gold_layer_transformation]
```

Every notebook ends with `dbutils.notebook.exit("Success")`, which ADF picks up as the activity output.

### Connection to Databricks

The linked service [ls_mta_subway_data_lake](linkedService/ls_mta_subway_data_lake.json) connects ADF to the Databricks workspace:

- **Authentication:** ADF's **managed identity (MSI)**, so no access token or password is stored in ADF.
- **Compute:** an existing all-purpose cluster, which is shared by every activity.
- **Notebook source:** activities run the notebooks from the workspace's Git folder (`/Repos/<user>/mta_subway_data_lake/...`), so ADF always runs the code that is committed to this repository.

### Shared activity settings

All notebook activities use the same policy:

| Setting | Value | Effect |
|---|---|---|
| Timeout | 10 minutes | A stuck notebook fails instead of running indefinitely. |
| Retries | 0 | A failure stops the run straight away, so it can be investigated. |
| Dependency condition | `Succeeded` | A downstream activity runs only if everything it depends on succeeded. |

Because every dependency uses `Succeeded`, a failure anywhere stops the rest of that layer and every layer after it. This way Silver and Gold are never built from partly loaded data.

## Pipelines

### pl_master

The entry point. It runs three *Execute Pipeline* activities in sequence. Each waits for its child pipeline to finish (`waitOnCompletion`), and the next layer starts only if the previous one succeeded. Run or schedule this pipeline to refresh the whole data lake.

![pl_master](https://github.com/user-attachments/assets/5629229d-9bcf-43c5-a492-3e325466dd6c)

### pl_bronze_layer_ingestion

Creates the `mta_bronze` schema, then runs the five ingestion notebooks in parallel, one per source file. They don't depend on each other because each reads a different file and writes a different table. Pipeline concurrency is set to 1, so a second run of this pipeline can't start while one is still in progress.

![pl_bronze_layer_ingestion](https://github.com/user-attachments/assets/2af510e0-cd3f-4c90-9f6c-f8f0112e22d3)

Details: [bronze/readme.md](../bronze/readme.md)

### pl_silver_layer_transformation

The only pipeline with a multi-step dependency graph. After `create_silver_schema`, the independent dimensions and lookups run in parallel. Each table that joins other Silver tables waits for them:

| Activity | Waits for |
|---|---|
| `dim_borough`, `dim_date`, `dim_entrance_exit`, `dim_inc_category`, `dim_line`, `lkp_station` | `create_silver_schema` |
| `fct_major_incident` | `dim_inc_category`, `dim_line` |
| `lkp_wifi_line` | `dim_line` |
| `dim_station` | `lkp_station`, `dim_borough` |
| `fct_wifi_location` | `lkp_station`, `dim_borough`, `dim_station` |

![pl_silver_layer_transformation](https://github.com/user-attachments/assets/8995bb78-47e9-467c-b131-5c9daac3d1e7)

Details: [silver/readme.md](../silver/readme.md)

### pl_gold_layer_transformation

Creates the `mta_gold` schema, then builds the four report tables in parallel. They don't depend on each other: each reads only from Silver, which is complete by the time this pipeline starts.

![pl_gold_layer_transformation](https://github.com/user-attachments/assets/340ec2ed-c712-4eb5-9b91-6a93d4c81691)

Details: [gold/readme.md](../gold/readme.md)

## Deploying the pipelines

To recreate the orchestration in your own ADF instance:

1. Import the linked service first, then the four pipelines (the master pipeline last, because it references the other three). You can do this through ADF Studio's Git integration, or by pasting each JSON into the resource's code view.
2. In the linked service, change `domain`, `workspaceResourceId` and `existingClusterId` to your own workspace and cluster.
3. Give ADF's managed identity access to the Databricks workspace (e.g. the *Contributor* role on the workspace resource).
4. Change the `notebookPath` of each activity to where the repo is cloned in your workspace.

The exported JSON doesn't include a trigger. To run the pipeline on a schedule, attach a schedule trigger to `pl_master`.
