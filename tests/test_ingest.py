"""Listing parser and incremental behaviour: add, update, delete and skip."""

import json
from dataclasses import replace

import pytest
from conftest import ROOT
from fake_sources import observations, population_body

from ingest import STATE_PATH, Http, LocalStore, load_state, parse_listing, run
from publish_control_tables import control_tables

BASE = "https://download.bls.gov/pub/time.series/pr/"


def test_listing_keeps_only_files_in_the_folder():
    html = (
        '<A HREF="/pub/time.series/">[To Parent Directory]</A><br>'
        '<A HREF="/pub/time.series/pr/pr.class">pr.class</A><br>'
        '<a href="pr.new%20file">relative and encoded</a>'
        '<A HREF="/pub/time.series/pr/sub/">sub</A>'
        '<A HREF="https://www.bls.gov/">elsewhere</A>'
        '<A HREF="?C=M;O=A">sort link</A>'
    )
    assert parse_listing(html, BASE) == {
        "pr.class": BASE + "pr.class",
        "pr.new file": BASE + "pr.new%20file",
    }


def rows(store):
    return {r["file_name"]: r for r in load_state(store).values()}


def test_first_run_lands_everything(tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    summary = run(http, store, sources)
    assert len(summary["added"]) == len(fake.files) + 1
    for row in rows(store).values():
        assert row["status"] == "active"
        assert (tmp_path / row["volume_path"]).stat().st_size == row["file_size_bytes"]


def test_second_run_skips_everything_and_rewrites_nothing(tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    before = {p: p.stat().st_mtime_ns for p in tmp_path.rglob("*") if p.is_file()}
    fake.requests.clear()

    summary = run(http, store, sources)

    assert not summary["added"] + summary["updated"] + summary["deleted"]
    assert len(summary["unchanged"]) == len(fake.files) + 1
    assert {p: p.stat().st_mtime_ns for p in tmp_path.rglob("*") if p.is_file()} == before
    data_requests = [status for path, _, status in fake.requests if "/pr/pr." in path]
    assert data_requests == [304] * len(fake.files)


def test_update_add_and_delete(tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    old = rows(store)["pr.data.0.Current"]["volume_path"]

    fake.files["pr.data.0.Current"] = observations(("PRS30006032", "2021", "Q01", "1.5"))
    fake.files["pr.footnote"] = b"footnote_code\tfootnote_text\r\n"
    del fake.files["pr.class"]
    summary = run(http, store, sources)

    assert summary["updated"] == ["bls_pr/pr.data.0.Current"]
    assert summary["added"] == ["bls_pr/pr.footnote"]
    assert summary["deleted"] == ["bls_pr/pr.class"]
    assert rows(store)["pr.class"]["status"] == "deleted"
    assert rows(store)["pr.data.0.Current"]["volume_path"] != old
    assert (tmp_path / old).is_file(), "landed versions are never removed"


def test_deleted_file_that_returns_is_active_again(tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    original = fake.files.pop("pr.class")
    run(http, store, sources)
    fake.files["pr.class"] = original

    assert run(http, store, sources)["added"] == ["bls_pr/pr.class"]
    assert rows(store)["pr.class"]["status"] == "active"


def test_population_change_is_detected_by_content_hash(tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    fake.population = population_body(range(2012, 2022))
    assert run(http, store, sources)["updated"] == ["us_population/population.json"]


@pytest.mark.parametrize("broken", ["listing", "population"])
def test_bad_response_leaves_state_untouched(tmp_path, fake, sources, http, broken):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    before = store.read(STATE_PATH)
    if broken == "listing":
        fake.files = {}
    else:
        fake.population = json.dumps({"data": []}).encode()
    with pytest.raises(RuntimeError):
        run(http, store, sources)
    assert store.read(STATE_PATH) == before


def test_inactive_source_is_left_alone(tmp_path, fake, sources, http):
    store = LocalStore(tmp_path)
    run(http, store, sources)
    switched_off = [replace(s, active_flag=s.source_name != "bls_pr") for s in sources]
    summary = run(http, store, switched_off)
    assert summary["unchanged"] == ["us_population/population.json"]
    assert not summary["deleted"]


def test_user_agent_follows_the_source_policy(tmp_path, fake, sources, http):
    run(http, LocalStore(tmp_path), sources)
    agents = {path == "/population": agent for path, agent, _ in fake.requests}
    assert agents == {False: "Test Person (test@example.com)", True: "metadata-ingest/1.0"}


def test_bls_403_is_explained(tmp_path, sources, http):
    blocked = [replace(s, request_headers_policy="default") for s in sources]
    with pytest.raises(RuntimeError, match="403 Forbidden"):
        run(http, LocalStore(tmp_path), blocked)


def test_contact_must_include_an_email():
    with pytest.raises(ValueError):
        Http("python-urllib")


def test_control_tables_fit_their_schemas(tmp_path, fake, sources, http):
    run(http, LocalStore(tmp_path), sources)
    for name, (table_rows, schema) in control_tables(ROOT / "config", tmp_path).items():
        assert table_rows, name
        assert {len(r) for r in table_rows} == {len(schema.split(", "))}, name
