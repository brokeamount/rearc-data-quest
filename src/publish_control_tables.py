"""Publish the three control tables as Delta tables so they can be queried with SQL.

config/*.yml stays the source of truth for source_config and pipeline_object_list, and the
JSON state file for ingestion_state. These tables are read-only copies, replaced each run.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

HERE = Path(globals().get("__file__", sys.argv[0])).resolve().parent
sys.path.insert(0, str(HERE))

import metadata  # noqa: E402


def state_rows(volume_path: str) -> list[tuple]:
    state = json.loads((Path(volume_path) / "state" / "ingestion_state.json").read_text())
    columns = [c.split()[0] for c in metadata.INGESTION_STATE_SCHEMA.split(", ")]
    return [tuple(row.get(c) for c in columns) for row in state]


def control_tables(config_dir: str, volume_path: str) -> dict[str, tuple[list[tuple], str]]:
    return {
        "source_config": (metadata.source_rows(config_dir), metadata.SOURCE_CONFIG_SCHEMA),
        "pipeline_object_list": (
            metadata.object_rows(config_dir),
            metadata.PIPELINE_OBJECT_SCHEMA,
        ),
        "ingestion_state": (state_rows(volume_path), metadata.INGESTION_STATE_SCHEMA),
    }


def main(argv: list[str] | None = None) -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--volume-path", required=True)
    parser.add_argument("--config-dir", default=str(HERE.parent / "config"))
    parser.add_argument("--schema", required=True, help="<catalog>.<schema>")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.getOrCreate()
    for name, (rows, schema) in control_tables(args.config_dir, args.volume_path).items():
        (
            spark.createDataFrame(rows, schema)
            .write.mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{args.schema}.{name}")
        )
        print(f"{args.schema}.{name}: {len(rows)} rows")


if __name__ == "__main__":
    main()
