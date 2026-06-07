## Databricks Project (Restaurant ML/Analytics)

![](diagrams/project_architecture.png)

Refer `commands_used.md` for ad-hoc SQL, Bash commands used in the project

## Deploying with Databricks Asset Bundles

This project ships a Databricks Asset Bundle (`databricks.yml`) targeting the
`sandpit` workspace. It manages the **code-authored** pipelines only:

| Resource | Source |
| --- | --- |
| `pipeline_ingest_eventhub` | `pipelines/pipeline_ingest_eventhub/transformations/` |
| `pipeline_bronze_to_gold` | `pipelines/pipeline_bronze_to_gold/transformations/` |

The managed SQL Server ingestion pipelines (`gw_ingestion_bronze`,
`gw_ingestion_silver`) are configured by hand and are **not** part of the bundle.

### Deploy

The EventHub connection string is supplied as a bundle variable (kept out of git).
Use a **Listen**-capable connection string (e.g. the `databricks-read-policy`).

```bash
cd projects/databricks-e2e-project

# Provide the Listen connection string via env (do not commit it):
export BUNDLE_VAR_eh_connection_string='Endpoint=sb://eh-ns-digital-sandpit.servicebus.windows.net/;SharedAccessKeyName=databricks-read-policy;SharedAccessKey=...'

databricks bundle validate -t sandpit -p sandpit
databricks bundle deploy   -t sandpit -p sandpit

# Run a pipeline on the remote workspace:
databricks bundle run pipeline_ingest_eventhub -t sandpit -p sandpit
```

Override other variables with `BUNDLE_VAR_eh_namespace`, `BUNDLE_VAR_eh_name`,
or `BUNDLE_VAR_catalog` if needed (defaults: `eh-ns-digital-sandpit`, `orders`, `fkong`).

### Exploration notebooks

`explorations/` is synced on deploy. `eventhub_explore.py` reads the EventHub
topic interactively; on serverless, streaming `display()` requires an explicit
`checkpointLocation` (already wired to a UC Volume path).

### Local runs via Databricks Connect (optional)

Plain PySpark exploration code can run locally against serverless:

```bash
uv add databricks-connect          # adds to pyproject.toml
# configure the `sandpit` profile for serverless, then run your script
```

Note: DLT/SDP pipelines themselves execute on the workspace (via `bundle run`),
not through Databricks Connect.
