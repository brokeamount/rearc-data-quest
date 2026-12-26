"""Gold (documented alternative, PySpark): the same three questions as gold_sql.sql.

Not listed as a pipeline library, because two definitions of one table cannot coexist.
The tests and notebooks/answers.py check these return exactly the rows the SQL does.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

QUARTERS = ["Q01", "Q02", "Q03", "Q04"]  # Q05 is the BLS annual average
FIRST_YEAR, LAST_YEAR = 2013, 2018
Q3_SERIES, Q3_PERIOD = "PRS30006032", "Q01"


def population_stats(population: DataFrame) -> DataFrame:
    """Q1."""
    return population.where(F.col("year").between(FIRST_YEAR, LAST_YEAR)).agg(
        F.lit(FIRST_YEAR).alias("first_year"),
        F.lit(LAST_YEAR).alias("last_year"),
        F.count("*").alias("year_count"),
        F.avg("population").alias("mean_population"),
        F.stddev_samp("population").alias("stddev_sample"),
        F.stddev_pop("population").alias("stddev_population"),
    )


def best_year_by_series(
    observations: DataFrame,
    series: DataFrame,
    sector: DataFrame,
    worker_class: DataFrame,
    measure: DataFrame,
    duration: DataFrame,
    seasonal: DataFrame,
) -> DataFrame:
    """Q2."""
    yearly = (
        observations.where(F.col("period").isin(QUARTERS))
        .groupBy("series_id", "year")
        .agg(F.sum("value").alias("total_value"), F.count("*").alias("quarters_counted"))
    )
    by_total = Window.partitionBy("series_id").orderBy(F.col("total_value").desc(), "year")
    best = yearly.withColumn("position", F.row_number().over(by_total)).where("position = 1")

    return (
        best.join(series, "series_id", "left")
        .join(sector, "sector_code", "left")
        .join(worker_class, "class_code", "left")
        .join(measure, "measure_code", "left")
        .join(duration, "duration_code", "left")
        .join(seasonal, "seasonal_code", "left")
        .select(
            "series_id",
            F.concat_ws(" | ", "series_title", "seasonal_text").alias("description"),
            F.col("measure_text").alias("measure"),
            F.col("sector_name").alias("sector"),
            F.col("class_text").alias("worker_class"),
            F.col("duration_text").alias("units"),
            F.col("seasonal_text").alias("seasonal_adjustment"),
            F.col("year").alias("best_year"),
            "total_value",
            "quarters_counted",
        )
    )


def series_with_population(observations: DataFrame, population: DataFrame) -> DataFrame:
    """Q3."""
    wanted = observations.where((F.col("series_id") == Q3_SERIES) & (F.col("period") == Q3_PERIOD))
    return wanted.join(population.select("year", "population"), "year", "left").select(
        "series_id", "year", "period", "value", "population"
    )


def all_gold(read) -> dict[str, DataFrame]:
    """Every Gold table, built from a function that returns a Silver table by name."""
    silver = "silver_bls_"
    return {
        "gold_population_stats": population_stats(read("silver_population")),
        "gold_best_year_by_series": best_year_by_series(
            *(
                read(silver + name)
                for name in (
                    "productivity",
                    "series",
                    "sector",
                    "class",
                    "measure",
                    "duration",
                    "seasonal",
                )
            )
        ),
        "gold_series_population": series_with_population(
            read(silver + "productivity"), read("silver_population")
        ),
    }
