"""Bronze: everything in the Volume, as strings, with audit columns.

One streaming table per bronze row in pipeline_object_list. Auto Loader reads each file
version exactly once.
"""

import sys

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.active()
sys.path.insert(0, spark.conf.get("source_dir"))

from metadata import INGESTION_STATE_SCHEMA, load_objects, load_sources  # noqa: E402
from transforms import clean_column_names  # noqa: E402

ROOT = spark.conf.get("raw_volume_path")
CONFIG = spark.conf.get("config_dir")
SOURCES = {s.source_name: s for s in load_sources(CONFIG)}

# Reader settings per file format. BLS files are unquoted, tab separated.
FORMATS = {
    "tsv": ("csv", {"sep": "\t", "header": "true", "quote": ""}),
    "text": ("text", {"wholeText": "true"}),
}


def define_bronze(obj) -> None:
    file_format, options = FORMATS[obj.options["format"]]
    pattern = obj.options["file_pattern"]
    path = f"{ROOT}/{SOURCES[obj.source_ref].target_subdir}"

    def load() -> DataFrame:
        stream = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", file_format)
            .option("recursiveFileLookup", "true")  # versions sit in <name>/<hash>/ folders
            .option("pathGlobFilter", pattern)  # matches the file name
            .options(**options)
            .load(path)
        )
        return clean_column_names(stream).select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )

    if obj.rules("warn"):
        load = dp.expect_all(obj.rules("warn"))(load)
    dp.table(name=obj.target_table, comment=f"Raw rows of every landed version of {pattern}")(load)


for bronze_object in load_objects(CONFIG, "bronze"):
    define_bronze(bronze_object)


@dp.materialized_view(name="bronze_ingestion_state", comment="Which file versions are current")
@dp.expect_all_or_fail({"has_path": "volume_path IS NOT NULL", "has_status": "status IS NOT NULL"})
def bronze_ingestion_state() -> DataFrame:
    return (
        spark.read.schema(INGESTION_STATE_SCHEMA)
        .option("multiLine", "true")
        .json(f"{ROOT}/state/ingestion_state.json")
    )
