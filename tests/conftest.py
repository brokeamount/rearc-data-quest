import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for folder in ("src", "src/pipeline", "scripts", "tests"):
    sys.path.insert(0, str(ROOT / folder))

from dataclasses import replace  # noqa: E402

from fake_sources import FakeSources  # noqa: E402

from ingest import Http  # noqa: E402
from metadata import load_sources  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    from local_pipeline import local_spark

    session = local_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def fake():
    server = FakeSources()
    yield server
    server.close()


@pytest.fixture
def sources(fake):
    """The real source_config rows, pointed at the local fake server."""
    urls = {"bls_pr": fake.bls_url, "us_population": fake.population_url}
    return [replace(s, base_url=urls[s.source_name]) for s in load_sources(ROOT / "config")]


@pytest.fixture
def http():
    return Http("Test Person (test@example.com)", pause=0)
