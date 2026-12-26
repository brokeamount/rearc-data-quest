"""Step 1: land every active source in a Volume as raw files, incrementally.

Reads config/source_config.yml, compares each remote file with ingestion_state, and
writes only what is new or changed. Layout under the Volume root:

    <target_subdir>/<file name>/<sha256[:16]>/<file name>   immutable, one per version
    state/ingestion_state.json                              one row per file

A version is never overwritten, so Auto Loader processes it exactly once. The state file
says which versions are current. It is written last, so a failed run changes nothing that
downstream tables read.

Runs as a Databricks job task or from any machine. --store sdk uploads to a Volume from
outside Databricks (needs databricks-sdk and a configured CLI profile).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple
from urllib.parse import unquote, urljoin, urlsplit

# Databricks python-file tasks do not always define __file__.
HERE = Path(globals().get("__file__", sys.argv[0])).resolve().parent
sys.path.insert(0, str(HERE))

from metadata import Source, load_sources  # noqa: E402

STATE_PATH = "state/ingestion_state.json"
DEFAULT_LOCAL_ROOT = "./local_volume"
GENERIC_USER_AGENT = "metadata-ingest/1.0"

log = logging.getLogger("ingest")


# ---------------------------------------------------------------- HTTP


class Response(NamedTuple):
    status: int
    body: bytes
    headers: dict[str, str]


class Http:
    """Small urllib wrapper: retries transient errors and paces its requests."""

    def __init__(self, contact: str, retries: int = 4, pause: float = 0.25, timeout: int = 60):
        if "@" not in contact:
            raise ValueError("contact must include an email address (BLS access policy)")
        self.contact = contact
        self.retries = retries
        self.pause = pause
        self.timeout = timeout

    def user_agent(self, policy: str) -> str:
        return self.contact if policy == "contact_user_agent" else GENERIC_USER_AGENT

    def get(self, url: str, policy: str, headers: dict[str, str] | None = None) -> Response:
        agent = self.user_agent(policy)
        request = urllib.request.Request(url, headers={"User-Agent": agent, **(headers or {})})
        for attempt in range(1, self.retries + 1):
            time.sleep(self.pause)
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as resp:
                    body = resp.read()
                    found = {k.lower(): v for k, v in resp.headers.items()}
                    expected = found.get("content-length")
                    if expected is not None and int(expected) != len(body):
                        raise OSError(f"truncated download: {len(body)} of {expected} bytes")
                    return Response(resp.status, body, found)
            except urllib.error.HTTPError as err:
                if err.code == 304:  # not modified since the validators we sent
                    return Response(304, b"", {})
                if err.code == 403:
                    raise RuntimeError(
                        f"403 Forbidden from {url}. BLS blocks automated clients that do not "
                        f"give contact details; check request_headers_policy and the "
                        f"User-Agent ({agent!r})."
                    ) from err
                if (err.code != 429 and err.code < 500) or attempt == self.retries:
                    raise
            except OSError:  # URLError, timeouts, resets, truncation
                if attempt == self.retries:
                    raise
            log.warning("retrying %s (attempt %d of %d)", url, attempt + 1, self.retries)
            time.sleep(2**attempt)
        raise AssertionError("unreachable")


# ---------------------------------------------------------------- storage


class LocalStore:
    """A plain directory. Inside Databricks, /Volumes/... behaves like one."""

    def __init__(self, root: str):
        self.root = Path(root)

    def read(self, path: str) -> bytes | None:
        target = self.root / path
        return target.read_bytes() if target.is_file() else None

    def exists(self, path: str) -> bool:
        return (self.root / path).is_file()

    def write(self, path: str, data: bytes) -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        # Write beside the target, then rename, so readers never see half a file.
        temporary = target.with_name(f".{target.name}.tmp")
        temporary.write_bytes(data)
        temporary.replace(target)


class VolumeStore:
    """A Unity Catalog Volume reached through the Files API, from outside Databricks."""

    def __init__(self, root: str):
        from databricks.sdk import WorkspaceClient

        self.root = root.rstrip("/")
        self.files = WorkspaceClient().files

    def read(self, path: str) -> bytes | None:
        from databricks.sdk.errors import NotFound

        try:
            return self.files.download(f"{self.root}/{path}").contents.read()
        except NotFound:
            return None

    def exists(self, path: str) -> bool:
        from databricks.sdk.errors import NotFound

        try:
            self.files.get_metadata(f"{self.root}/{path}")
        except NotFound:
            return False
        return True

    def write(self, path: str, data: bytes) -> None:
        full = f"{self.root}/{path}"
        self.files.create_directory(full.rsplit("/", 1)[0])
        self.files.upload(full, io.BytesIO(data), overwrite=True)


# ---------------------------------------------------------------- discovery and state


def parse_listing(html: str, base_url: str) -> dict[str, str]:
    """Return {file name: absolute url} for every file directly inside base_url.

    Sub-folders, the parent-directory link and anything outside the folder are ignored,
    so no file name is ever hardcoded.
    """
    base_path = urlsplit(base_url).path
    files = {}
    for href in re.findall(r'<a\s+href="([^"]+)"', html, flags=re.IGNORECASE):
        url = urljoin(base_url, href)
        path = urlsplit(url).path
        if not path.startswith(base_path):
            continue
        name = unquote(path[len(base_path) :])
        if name and "/" not in name and not name.startswith((".", "_", "?")):
            files[name] = url
    return files


def discover(http: Http, source: Source) -> dict[str, str]:
    """What the source offers right now: {file name: url}."""
    if source.source_type == "rest_api":
        return {source.file_name: source.base_url}
    page = http.get(source.base_url, source.request_headers_policy).body
    listing = parse_listing(page.decode("utf-8", "replace"), source.base_url)
    if not listing:
        # An empty page is far more likely an outage than every file being deleted.
        raise RuntimeError(f"no files found at {source.base_url}; state left unchanged")
    return listing


def load_state(store) -> dict[tuple[str, str], dict]:
    raw = store.read(STATE_PATH)
    if raw is None:
        return {}
    return {(r["source_name"], r["file_name"]): r for r in json.loads(raw)}


def check_payload(source: Source, body: bytes) -> None:
    """Never replace a good snapshot with an error page or an empty result."""
    if not body:
        raise RuntimeError(f"{source.source_name}: empty response body")
    if source.source_type == "rest_api":
        records = json.loads(body).get("data")
        if not records:
            raise RuntimeError(f"{source.source_name}: response has no 'data' records")


# ---------------------------------------------------------------- sync


def sync_file(http: Http, store, source: Source, name: str, url: str, previous: dict | None):
    """Fetch one file if it changed. Returns (state row, outcome)."""
    current = previous if previous and previous["status"] == "active" else None
    headers = {}
    # Only ask "has it changed?" if we still hold the copy we would be keeping.
    if current and store.exists(current["volume_path"]):
        if current.get("etag"):
            headers["If-None-Match"] = current["etag"]
        if current.get("last_modified"):
            headers["If-Modified-Since"] = current["last_modified"]

    response = http.get(url, source.request_headers_policy, headers)
    if response.status == 304:
        return current, "unchanged"
    check_payload(source, response.body)

    sha256 = hashlib.sha256(response.body).hexdigest()
    path = f"{source.target_subdir}/{name}/{sha256[:16]}/{name}"
    validators = {
        "etag": response.headers.get("etag"),
        "last_modified": response.headers.get("last-modified"),
    }
    if current and current["content_sha256"] == sha256 and store.exists(path):
        return {**current, **validators}, "unchanged"

    if not store.exists(path):  # content seen before (A, B, A again) is already landed
        store.write(path, response.body)
    row = {
        "source_name": source.source_name,
        "file_name": name,
        "remote_url": url,
        **validators,
        "content_sha256": sha256,
        "file_size_bytes": len(response.body),
        "status": "active",
        "last_ingested_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "volume_path": path,
    }
    return row, "updated" if current else "added"


def run(http: Http, store, sources: list[Source]) -> dict[str, list[str]]:
    """Bring the Volume up to date with every active source."""
    before = load_state(store)
    state = dict(before)
    summary = {"added": [], "updated": [], "unchanged": [], "deleted": []}

    for source in (s for s in sources if s.active_flag):
        offered = discover(http, source)
        for name, url in sorted(offered.items()):
            key = (source.source_name, name)
            state[key], outcome = sync_file(http, store, source, name, url, before.get(key))
            summary[outcome].append(f"{source.source_name}/{name}")
            log.info(
                "%-9s %s/%s (%d bytes)",
                outcome,
                source.source_name,
                name,
                state[key]["file_size_bytes"],
            )
        for key, row in before.items():
            if key[0] == source.source_name and key[1] not in offered and row["status"] == "active":
                state[key] = {**row, "status": "deleted"}
                summary["deleted"].append("/".join(key))
                log.info("deleted   %s (landed versions are kept)", "/".join(key))

    if state != before:
        rows = [state[key] for key in sorted(state)]
        store.write(STATE_PATH, json.dumps(rows, indent=2).encode())
    return summary


# ---------------------------------------------------------------- entry point


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    env = os.environ.get
    parser = argparse.ArgumentParser(description="Land all active sources in a Volume.")
    parser.add_argument(
        "--volume-path",
        default=env("RAW_VOLUME_PATH", DEFAULT_LOCAL_ROOT),
        help="/Volumes/<catalog>/<schema>/<volume> or a local folder (env RAW_VOLUME_PATH)",
    )
    parser.add_argument(
        "--contact",
        default=env("BLS_CONTACT"),
        help='User-Agent for sources that require it, "Name (email)" (env BLS_CONTACT)',
    )
    parser.add_argument("--config-dir", default=str(HERE.parent / "config"))
    parser.add_argument("--store", choices=["fs", "sdk"], default="fs")
    args = parser.parse_args(argv)
    if not args.contact:
        parser.error("--contact (or BLS_CONTACT) is required by the BLS access policy")
    return args


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    args = parse_args(argv)
    store_class = VolumeStore if args.store == "sdk" else LocalStore
    summary = run(Http(args.contact), store_class(args.volume_path), load_sources(args.config_dir))
    log.info("summary: %s", {outcome: len(keys) for outcome, keys in summary.items()})


if __name__ == "__main__":
    main()
