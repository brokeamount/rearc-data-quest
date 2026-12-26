"""Generic Silver transformation, driven by a pipeline_object_list row.

Nothing here depends on Databricks, so it all runs in a local Spark session.
"""

from __future__ import annotations

import re

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

INTEGER_TYPES = {"int", "bigint"}


def clean_column_names(df: DataFrame) -> DataFrame:
    """BLS header cells are padded ('series_id        ') and Delta rejects spaces."""
    return df.toDF(*[c.strip().lower() for c in df.columns])


def current_rows(bronze: DataFrame, state: DataFrame, volume_root: str) -> DataFrame:
    """Keep rows from the file versions that ingestion_state marks as active.

    Bronze is append-only and keeps every version ever landed. This filter is what makes
    a changed or deleted source file show up correctly downstream.
    """
    prefix = "^.*?" + re.escape(volume_root.rstrip("/") + "/")
    active = state.where("status = 'active'").select(F.col("volume_path").alias("_path"))
    return (
        bronze.withColumn("_path", F.regexp_replace("_source_file", prefix, ""))
        .join(active, "_path", "left_semi")
        .drop("_path")
    )


def json_records(df: DataFrame, records_field: str, columns: list[dict]) -> DataFrame:
    """One row per element of document[records_field], with every field as a string."""
    fields = ", ".join(f"`{c.get('source', c['name'])}`: string" for c in columns)
    schema = f"`{records_field}` array<struct<{fields}>>"
    return df.select(
        F.inline(F.from_json("value", schema)[records_field]), "_source_file", "_ingested_at"
    )


def conform(df: DataFrame, columns: list[dict]) -> DataFrame:
    """Trim, rename and type the listed columns.

    Empty strings become NULL, and try_cast turns a bad value into NULL (caught by an
    expectation) instead of failing the whole update under ANSI mode.
    """
    selected = []
    for column in columns:
        name, kind = column["name"], column["type"]
        text = f"nullif(trim(`{column.get('source', name)}`), '')"
        if kind == "string":
            expression = text
        elif kind in INTEGER_TYPES:  # "2013.0" must still become 2013
            expression = f"try_cast(try_cast({text} AS decimal(38, 6)) AS {kind})"
        else:
            expression = f"try_cast({text} AS {kind})"
        selected.append(F.expr(expression).alias(name))
    return df.select(*selected, "_source_file", "_ingested_at")


def deduplicate(df: DataFrame, keys: list[str]) -> DataFrame:
    """One row per primary key, flagging keys whose duplicate rows disagreed.

    pr.data.0.Current is a subset of pr.data.1.AllData, so most current-year rows arrive
    twice.
    """
    values = [c for c in df.columns if c not in keys and not c.startswith("_")]
    variants = F.collect_set(F.struct(*values)).over(Window.partitionBy(*keys))
    newest = Window.partitionBy(*keys).orderBy(F.col("_source_file").desc())
    return (
        df.withColumn("_duplicates_agree", F.size(variants) <= 1)
        .withColumn("_row", F.row_number().over(newest))
        .where("_row = 1")
        .drop("_row")
    )


def build_silver(obj, bronze: DataFrame, state: DataFrame, volume_root: str) -> DataFrame:
    columns = obj.options["columns"]
    rows = current_rows(bronze, state, volume_root)
    if "records_field" in obj.options:
        rows = json_records(rows, obj.options["records_field"], columns)
    return deduplicate(conform(rows, columns), obj.primary_keys)
