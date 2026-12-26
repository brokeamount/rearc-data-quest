"""Silver: the current snapshot, trimmed, typed and deduplicated.

One materialized view per silver row in pipeline_object_list, with that row's columns,
primary keys and quality rules.
"""

import sys

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

spark = SparkSession.active()
sys.path.insert(0, spark.conf.get("source_dir"))

from metadata import load_objects  # noqa: E402
from transforms import build_silver  # noqa: E402

ROOT = spark.conf.get("raw_volume_path")


def define_silver(obj) -> None:
    def build() -> DataFrame:
        return build_silver(
            obj,
            spark.read.table(obj.source_ref),
            spark.read.table("bronze_ingestion_state"),
            ROOT,
        )

    for action, expect in (
        ("warn", dp.expect_all),
        ("drop", dp.expect_all_or_drop),
        ("fail", dp.expect_all_or_fail),
    ):
        if obj.rules(action):
            build = expect(obj.rules(action))(build)
    dp.materialized_view(name=obj.target_table)(build)


for silver_object in load_objects(spark.conf.get("config_dir"), "silver"):
    define_silver(silver_object)
