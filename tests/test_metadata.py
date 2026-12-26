import pytest
from conftest import ROOT
from local_pipeline import gold_statements

from metadata import Source, load_objects, load_sources, object_rows, source_rows

CONFIG = ROOT / "config"


def test_source_config_loads():
    by_name = {s.source_name: s for s in load_sources(CONFIG)}
    assert by_name["bls_pr"].source_type == "http_directory"
    assert by_name["bls_pr"].request_headers_policy == "contact_user_agent"
    assert by_name["us_population"].source_type == "rest_api"
    assert by_name["us_population"].file_name == "population.json"


@pytest.mark.parametrize(
    "change",
    [
        {"source_type": "ftp"},
        {"request_headers_policy": "spoof_a_browser"},
        {"source_type": "rest_api", "file_name": None},
        {"base_url": "https://example.com/no-trailing-slash"},
    ],
)
def test_bad_source_rows_are_rejected(change):
    row = {
        "source_name": "x",
        "source_type": "http_directory",
        "base_url": "https://example.com/",
        "target_subdir": "x",
        "active_flag": True,
        "request_headers_policy": "default",
    }
    with pytest.raises(ValueError):
        Source(**{**row, **change})


def test_lineage_only_points_at_things_that_exist():
    objects = load_objects(CONFIG)
    known = {s.source_name for s in load_sources(CONFIG)} | {o.object_name for o in objects}
    for obj in objects:
        for ref in obj.source_ref.split(","):
            assert ref.strip() in known, f"{obj.object_name} reads unknown {ref}"


def test_gold_rows_match_gold_sql():
    declared = {o.object_name: o.rules("warn") for o in load_objects(CONFIG, "gold")}
    in_sql = {name: rules for name, (rules, _) in gold_statements().items()}
    assert declared == in_sql


def test_control_table_rows():
    assert len(source_rows(CONFIG)) == 2
    assert {row[1] for row in object_rows(CONFIG)} == {"bronze", "silver", "gold"}
