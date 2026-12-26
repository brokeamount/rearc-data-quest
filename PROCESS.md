# Process

## Architecture

### Metadata-driven
Three control tables describe the pipeline:

- **source_config**: each external source, its type (`http_directory` or `rest_api`), URL,
  target folder, header policy and on/off flag. Another source of either type is one new row.
- **ingestion_state**: one row per file: URL, ETag, Last-Modified, SHA-256, size, status
  (`active` or `deleted`), last ingested time and Volume path.
- **pipeline_object_list**: each table with its layer, input, keys, column types and quality
  rules. A new tab-separated code table needs a Bronze row and a Silver row, no Python.

The first and third are YAML in git, so a change is reviewed and deployed like code. State is a
JSON file in the Volume, so ingestion behaves the same inside and outside Databricks. All three
are published as Delta tables for querying. Those copies are read-only: editing them does
nothing. If the client's operators needed to change sources without a release, I would make
the Delta tables authoritative and add change auditing.

Limits of the approach: a new file format or a new kind of source still needs code, and Gold
logic is deliberately SQL, not metadata.

### Re-running ingestion safely
- The BLS folder listing is parsed on every run; no file names are written down.
- Conditional requests (`If-None-Match`, `If-Modified-Since`) let BLS answer 304 for unchanged
  files. The population API sends no validators, so it is compared by SHA-256.
- Each version is written once, to `<folder>/<file>/<hash>/<file>`, and never overwritten.
  Auto Loader therefore processes it once.
- A removed file is marked `deleted`; its history stays in Bronze and Silver stops using it.
- The state file is written last. An empty listing or an API response with no records fails
  the run and leaves the previous state in place.

### Layers
- **Bronze** (streaming tables): every version of every row, as strings, with `_source_file`
  and `_ingested_at`. Warn-only expectations: keys present, no rescued (unexpected) fields.
  A missing column fails the update when Silver selects it.
- **Silver** (materialized views): only rows from active versions; trimmed (BLS pads headers
  and values), typed with `try_cast`, one row per primary key. Bad observations are dropped
  and counted. A malformed population document fails the update.
- **Gold** (materialized views): one per question.

The API is `from pyspark import pipelines as dp`, which the current
[Python reference](https://docs.databricks.com/aws/en/dlt-ref/python-ref) uses; `import dlt`
is the older name.

### SQL primary, PySpark alternative
The Gold questions are joins, grouping and ranking. SQL says that most directly, and analysts
who own the answers can read and change it. PySpark is used where code generates many tables
from metadata (Bronze and Silver). `gold_pyspark.py` implements the same three questions and
is tested to return identical rows.

### Decisions where the brief was open
- **Q1:** sample standard deviation (`stddev_samp`) is the answer, treating six years as a
  sample of an ongoing series. The population figure (`stddev_pop`) is in the next column.
- **Q2, periods:** `pr.period` defines Q01-Q04 as quarters and Q05 as the annual average.
  Adding Q05 would count the year twice, so it is excluded. 54 of 337 series have only Q05
  rows and therefore do not appear.
- **Q2, ties and partial years:** ties go to the earliest year. `quarters_counted` exposes a
  winning year with fewer than four quarters (one series: PRS32006212, 1987, three).
- **Q2, meaning:** many series are percent changes or indexes. Summing them follows the
  question's definition, but it is not an economic total; `units` is in the output so nobody
  mistakes it for one.
- **Labels:** BLS's own `series_title` plus seasonal adjustment, with measure, sector, worker
  class and units as separate columns.
- **Data files:** `pr.data.0.Current` is a subset of `pr.data.1.AllData`. Both are loaded and
  deduplicated on (series, year, period); a disagreement is counted by an expectation.
- **Q3:** left join, so years without a population figure stay, with NULL. The API has no 2020.

## Trade-offs and what I would do next

- **Schema drift:** unexpected fields are only counted and a missing column fails the update.
  Production should alert on the warning and version the expected schema per source.
- **Data volume:** about 6 MB, so simple downloads, in-memory hashing and full recomputation
  of Silver are fine. At larger scale: stream downloads to disk, and apply changes to Silver
  with `AUTO CDC` instead of recomputing. A changed file is stored again in full.
- **Retention:** versions accumulate. Add a lifecycle rule once the client says how much
  history they need.
- **Cost:** serverless, triggered (not continuous), daily. BLS publishes this data about
  quarterly, so a release-calendar trigger could replace the daily check.
- **Access control:** analysts get `SELECT` on Gold only (`sql/grants_analyst.sql`). Next:
  separate catalogs per environment and a service principal for prod (commented in the bundle).
- **Monitoring:** next would be job failure notifications, alerts on expectation counts from
  the pipeline event log, and a freshness check on `ingestion_state`.
- **Concurrency:** the job allows one run at a time. Running the laptop upload while the job
  runs is not protected.

## AI usage

I used an AI agent (Grok Bot) heavily. I gave it the design I wanted, a parameterized pipeline
in which sources, targets and incremental state are defined in control tables, and it wrote
the code, tests, bundle, CI workflow and first draft of this document.

How the output was checked before submission:
- Ingestion was run against the real BLS folder and population API, then run again to confirm
  that all 13 files were skipped.
- The real pipeline files were run in local Spark 4.1 (ANSI mode on) over that data.
- All three answers were computed in Spark SQL, PySpark and plain Python and compared.
- 30 tests cover add, update, delete, skip, bad responses, trimming and the calculations.
- The bundle passed `databricks bundle validate` for both targets against a local mock of the
  workspace API, which checks configuration only.

Errors found by running it and fixed: an unquoted `decimal(18,3)` in the YAML that parsed as
two fields, and stray escape characters in generated SQL expressions.

Local runs cannot check Auto Loader, Delta, or Free Edition's network rules.

## Live run on Databricks Free Edition (2026-12-25)

- Deployed with `databricks bundle deploy -t dev` to `https://dbc-15dc46cf-e9fd.cloud.databricks.com`.
  The schema `workspace.rearc_data_quest` was created with the CLI first, because development
  mode prefixes schemas the bundle manages (it would have become
  `dev_mohamed_o_sharif_rearc_data_quest`). The bundle created the Volume `raw_landing`.
- `databricks bundle run ingest -t dev` succeeded end to end on serverless compute. The ingest
  task downloaded all 12 BLS files and the population API response directly from inside
  Databricks into `/Volumes/workspace/rearc_data_quest/raw_landing/` (13 added), so no upload
  from outside was needed. Free Edition did not block outbound access to either source.
- The control tables were published, and the serverless pipeline update completed.
- Checked with SQL on the Serverless Starter Warehouse: all 23 tables exist (9 Bronze,
  8 Silver, 3 Gold, 3 control). Q1 mean 322,069,808, sample standard deviation 4,158,441.04,
  population standard deviation 3,796,119.94. Q2 returned 283 series, all with BLS labels.
  Q3 returned 39 rows for PRS30006032 Q01, 1988-2026.

## Retrospective: what was hardest

- **BLS 403:** BLS rejects automated requests with no contact details. The fix is an honest
  `User-Agent` with name and email, set per source by `request_headers_policy`, not a fake
  browser string.
- **Whitespace:** headers such as `series_id        ` and padded values break joins silently
  if only the data is trimmed, or only the headers.
- **Q05:** nothing in the data file says Q05 is an annual average; `pr.period` and `pr.txt` do.
- **The API's numbers:** population arrives as a float inside a nested `data` array, so it has
  to go through a decimal before becoming an integer.
- **Change and delete handling:** Auto Loader only appends, so "which version is current" has
  to be explicit state that Silver joins against.
