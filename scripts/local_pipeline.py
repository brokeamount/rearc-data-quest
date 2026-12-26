"""Run the real pipeline files in a local Spark session.

Open source Spark has neither Databricks expectations nor Auto Loader. This stands in for
both: the dp decorators record each table, "cloudFiles" becomes a batch read, expectations
are applied as counts and filters, and every table is registered as a temp view under its
own name. The Gold SQL file is run statement by statement the same way.

What it cannot check: Auto Loader's incremental file tracking and Delta behaviour.
"""

from __future__ import annotations

import re
import runpy
import sys
import types
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT_DIR = Path(__file__).resolve().parents[1]
PIPELINE_DIR = ROOT_DIR / "src" / "pipeline"

GOLD_STATEMENT = re.compile(
    r"CREATE OR REFRESH MATERIALIZED VIEW (\w+) \((.*?)\)\s*COMMENT '[^']*'\s*AS\s+(.*)",
    re.DOTALL,
)
CONSTRAINT = re.compile(r"CONSTRAINT (\w+)\s+EXPECT \((.*)\)", re.DOTALL)


def gold_statements() -> dict[str, tuple[dict[str, str], str]]:
    """{table: ({rule: expression}, select statement)} parsed from gold_sql.sql."""
    sql = (PIPELINE_DIR / "gold_sql.sql").read_text()
    sql = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
    statements = {}
    for chunk in filter(str.strip, sql.split(";")):
        name, constraints, select = GOLD_STATEMENT.search(chunk).groups()
        statements[name] = (dict(CONSTRAINT.findall(constraints.strip())), select)
    return statements


class _Recorder(types.ModuleType):
    """Looks like pyspark.pipelines."""

    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.tables = []  # (name, function), in definition order

    def _define(self, name=None, **_):
        def decorate(fn):
            self.tables.append((name or fn.__name__, fn))
            return fn

        return decorate

    table = materialized_view = _define

    @staticmethod
    def _expect(action, rules):
        def decorate(fn):
            fn.__dict__.setdefault("rules", []).append((action, rules))
            return fn

        return decorate

    def expect_all(self, rules):
        return self._expect("warn", rules)

    def expect_all_or_drop(self, rules):
        return self._expect("drop", rules)

    def expect_all_or_fail(self, rules):
        return self._expect("fail", rules)


class _AutoLoader:
    def __init__(self, spark):
        self.spark, self.settings = spark, {}

    def format(self, name):
        assert name == "cloudFiles"
        return self

    def option(self, key, value):
        self.settings[key] = value
        return self

    def options(self, **kwargs):
        self.settings.update(kwargs)
        return self

    def load(self, path):
        settings = dict(self.settings)
        file_format = settings.pop("cloudFiles.format")
        df = self.spark.read.format(file_format).options(**settings).load(path)
        df = df.select("*", "_metadata")
        if file_format == "csv":  # Auto Loader adds this column; a batch read does not
            df = df.withColumn("_rescued_data", F.lit(None).cast("string"))
        return df


class _PipelineSpark:
    def __init__(self, spark, conf):
        self._spark = spark
        self.conf = types.SimpleNamespace(get=conf.__getitem__)

    @property
    def read(self):
        return self._spark.read

    @property
    def readStream(self):
        return _AutoLoader(self._spark)


def _apply(name: str, df: DataFrame, rules: list, report: dict) -> None:
    failed = {}
    for action, expressions in rules:
        for rule, expression in expressions.items():
            good = F.coalesce(F.expr(expression), F.lit(False))
            count = df.where(~good).count()
            if count:
                failed[rule] = count
                if action == "fail":
                    raise AssertionError(f"{name}: expectation {rule} failed")
            if action == "drop":
                df = df.where(good)
    df = df.cache()
    df.createOrReplaceTempView(name)
    report[name] = {"rows": df.count(), "failed": failed}


def run_pipeline(spark: SparkSession, volume_root: str) -> dict[str, dict]:
    """Build every table. Returns {table: {"rows": n, "failed": {rule: count}}}."""
    import pyspark

    conf = {
        "raw_volume_path": volume_root,
        "config_dir": str(ROOT_DIR / "config"),
        "source_dir": str(ROOT_DIR / "src"),
    }
    recorder = _Recorder()
    saved_module = sys.modules.get("pyspark.pipelines")
    saved_attr = getattr(pyspark, "pipelines", None)
    saved_active = SparkSession.__dict__["active"]
    sys.modules["pyspark.pipelines"] = pyspark.pipelines = recorder
    SparkSession.active = staticmethod(lambda: _PipelineSpark(spark, conf))
    try:
        spark.catalog.clearCache()
        for layer in ("bronze", "silver"):
            runpy.run_path(str(PIPELINE_DIR / f"{layer}.py"))
        report = {}
        # silver reads bronze_ingestion_state, so build that first
        for name, fn in sorted(recorder.tables, key=lambda t: t[0] != "bronze_ingestion_state"):
            _apply(name, fn(), getattr(fn, "rules", []), report)
        for name, (rules, select) in gold_statements().items():
            _apply(name, spark.sql(select), [("warn", rules)], report)
        return report
    finally:
        SparkSession.active = saved_active
        if saved_module is not None:
            sys.modules["pyspark.pipelines"] = saved_module
        if saved_attr is not None:
            pyspark.pipelines = saved_attr


def local_spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[4]")
        .appName("local-pipeline")
        .config("spark.sql.ansi.enabled", "true")  # as on Databricks serverless
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )
