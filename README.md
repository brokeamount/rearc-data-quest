# BLS productivity and US population on Databricks

A metadata-driven medallion pipeline. Sources, tables and incremental state live in control
tables; the code reads them instead of naming files or tables itself.

```
config/source_config.yml          state/ingestion_state.json
          │                              ▲
          ▼                              │
 BLS pr/ folder ─┐                       │
                 ├─ ingest.py ──► Volume (one immutable copy per file version)
 Population API ─┘                       │
                                         ▼   Spark Declarative Pipeline
config/pipeline_object_list.yml ──► Bronze ──► Silver ──► Gold (3 tables)
```

See [PROCESS.md](PROCESS.md) for design decisions, trade-offs and how AI was used.

## Layout

| Path | What it is |
|---|---|
| `config/source_config.yml` | One row per source |
| `config/pipeline_object_list.yml` | One row per Bronze, Silver and Gold table: lineage, keys, types, rules |
| `src/metadata.py` | Loads and validates the control rows; Delta schemas |
| `src/ingest.py` | Incremental ingestion (standard library HTTP) |
| `src/publish_control_tables.py` | Writes the three control tables to Delta |
| `src/transforms.py` | Generic Silver logic: current versions, trim and type, deduplicate |
| `src/pipeline/bronze.py`, `silver.py` | Generate tables from the object list |
| `src/pipeline/gold_sql.sql` | Gold, primary (Spark SQL) |
| `src/pipeline/gold_pyspark.py` | Gold, documented alternative (PySpark) |
| `resources/`, `databricks.yml` | Asset bundle: schema, Volume, job, pipeline; `dev` and `prod` |
| `.github/workflows/ci-cd.yml` | Lint, test, validate, deploy |
| `sql/grants_analyst.sql` | Read-only analyst access to Gold |
| `notebooks/answers.py` | Shows the three answers and compares SQL with PySpark |
| `scripts/`, `tests/` | Local Spark run and unit tests |

## Run it on Databricks Free Edition

1. Sign up at <https://www.databricks.com/learn/free-edition>.
2. Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) and sign in:
   `databricks auth login --host https://<your-workspace>.cloud.databricks.com`
3. Deploy and run:
   ```bash
   databricks bundle deploy -t dev
   databricks bundle run ingest -t dev     # ingest, publish control tables, refresh pipeline
   ```
4. Open `notebooks/answers.py` in the workspace and Run all (the widgets default to
   `workspace` and `rearc_data_quest`).

The schema `workspace.rearc_data_quest` is created once, outside the bundle, because in
development mode the bundle would prefix a schema it manages with `dev_<you>_`:

```bash
databricks schemas create rearc_data_quest workspace
```

The bundle creates the managed Volume `workspace.rearc_data_quest.raw_landing`.

### If the ingest task cannot reach the sources

Free Edition only allows outbound traffic to
[a limited set of trusted domains](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
If the `ingest` task fails to connect, run ingestion from your own machine. It uploads to
the same Volume with the same state file, and the rest of the job runs in Databricks:

```bash
pip install databricks-sdk PyYAML
python src/ingest.py --store sdk \
  --volume-path /Volumes/workspace/rearc_data_quest/raw_landing \
  --contact "Your Name (you@example.com)"
databricks bundle run ingest -t dev --only publish_control_tables+
```

## Run it locally

Needs Python 3.11+ and Java 17.

```bash
pip install -r requirements-dev.txt
pytest
python src/ingest.py --volume-path /tmp/volume --contact "Your Name (you@example.com)"
python scripts/verify_local.py /tmp/volume
```

The local run executes the real pipeline files with a small stand-in for expectations and
Auto Loader, then checks each answer three ways: Spark SQL, PySpark, and plain Python.

## Results (local run on data pulled 2026-12-25)

| Question | Result |
|---|---|
| Q1 mean US population, 2013-2018 | 322,069,808 |
| Q1 standard deviation | 4,158,441.04 (sample); 3,796,119.94 (population) |
| Q2 | 283 series. 54 more publish annual averages only, so have no quarters to sum |
| Q3 | 39 rows, 1988-2026; population present for 2013-2019 and 2021-2024 |

The same results came back from the live run on Databricks Free Edition on 2026-12-25, in
`workspace.rearc_data_quest`. See PROCESS.md.

## Deploy to prod and CI/CD

`databricks bundle deploy -t prod`, or push a `v*` tag. To enable the Databricks jobs in
GitHub Actions, add repository variable `DATABRICKS_HOST` and secret `DATABRICKS_TOKEN`, and
require a reviewer on the `prod` environment.
