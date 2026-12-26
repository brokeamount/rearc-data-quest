"""The real pipeline files over small fake sources, through local Spark."""

from decimal import Decimal
from statistics import mean, pstdev, stdev

import pytest
from fake_sources import observations
from gold_pyspark import all_gold
from local_pipeline import run_pipeline

from ingest import LocalStore, run
from metadata import INGESTION_STATE_SCHEMA, load_objects
from publish_control_tables import state_rows
from transforms import clean_column_names, conform, current_rows, deduplicate


def test_headers_and_values_are_trimmed_and_typed(spark):
    raw = spark.createDataFrame(
        [("PRS1   ", "Q01  ", "      2.5", "f", "t"), ("PRS2", "Q02", "n/a", "f", "t")],
        ["series_id        ", "period", "       value", "_source_file", "_ingested_at"],
    )
    columns = [
        {"name": "series_id", "type": "string"},
        {"name": "period", "type": "string"},
        {"name": "value", "type": "decimal(18,3)"},
    ]
    result = conform(clean_column_names(raw), columns).collect()
    assert [(r.series_id, r.period, r.value) for r in result] == [
        ("PRS1", "Q01", Decimal("2.500")),
        ("PRS2", "Q02", None),
    ]


def test_current_rows_follow_the_state_table(spark):
    bronze = spark.createDataFrame(
        [("old", "file:///vol/a/f/1111/f"), ("new", "dbfs:/vol/a/f/2222/f")],
        ["v", "_source_file"],
    )
    state = spark.createDataFrame(
        [("s", "f", "u", None, None, "h", 1, "active", "t", "a/f/2222/f")],
        INGESTION_STATE_SCHEMA,
    )
    assert [r.v for r in current_rows(bronze, state, "/vol").collect()] == ["new"]


def test_duplicates_collapse_and_conflicts_are_flagged(spark):
    df = spark.createDataFrame(
        [("a", 1, "x"), ("a", 1, "x"), ("b", 1, "x"), ("b", 2, "y")],
        ["k", "v", "_source_file"],
    )
    result = {r.k: r._duplicates_agree for r in deduplicate(df, ["k"]).collect()}
    assert result == {"a": True, "b": False}


@pytest.fixture
def built(spark, tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    report = run_pipeline(spark, str(tmp_path))
    return spark, store, report, str(tmp_path)


def test_every_listed_object_is_built_with_clean_expectations(built):
    _, _, report, _ = built
    from conftest import ROOT

    for obj in load_objects(ROOT / "config"):
        assert obj.object_name in report
        assert not report[obj.object_name]["failed"], obj.object_name


def test_q1_population_mean_and_both_standard_deviations(built):
    spark, *_ = built
    row = spark.table("gold_population_stats").first()
    window = [1000 + y - 2012 for y in range(2013, 2019)]
    assert row.year_count == 6
    assert row.mean_population == pytest.approx(mean(window))
    assert row.stddev_sample == pytest.approx(stdev(window))
    assert row.stddev_population == pytest.approx(pstdev(window))


def test_q2_best_year_excludes_q05_and_is_labelled(built):
    spark, *_ = built
    result = {r.series_id: r for r in spark.table("gold_best_year_by_series").collect()}
    best = result["PRS30006011"]
    assert (best.best_year, best.total_value, best.quarters_counted) == (1996, 7, 2)
    assert best.description == "A title | Seasonal Adjusted"
    assert (best.sector, best.measure) == ("Manufacturing", "Employment")
    assert "PRS30006081" not in result, "annual averages only, so no quarters to sum"


def test_q3_joins_population_where_available(built):
    spark, *_ = built
    result = spark.table("gold_series_population").orderBy("year").collect()
    assert [(r.year, r.value, r.population) for r in result] == [
        (2013, Decimal("0.500"), 1001),
        (2020, Decimal("-7.000"), None),
    ]


def test_sql_and_pyspark_return_identical_rows(built):
    spark, *_ = built
    for name, alternative in all_gold(spark.table).items():
        primary = spark.table(name)
        assert primary.columns == alternative.columns, name
        assert primary.exceptAll(alternative).count() == 0, name
        assert alternative.exceptAll(primary).count() == 0, name


def test_changed_and_deleted_source_data_reaches_gold(built, fake, sources, http):
    spark, store, _, root = built
    del fake.files["pr.data.0.Current"]
    fake.files["pr.data.1.AllData"] = observations(("PRS30006032", "2014", "Q01", "3"))
    run(http, store, sources)
    run_pipeline(spark, root)

    result = spark.table("gold_series_population").collect()
    assert [(r.year, r.value) for r in result] == [(2014, Decimal("3.000"))]
    assert spark.table("bronze_bls_raw").count() > 1, "bronze keeps history"
    assert any(r[7] == "deleted" for r in state_rows(root))
