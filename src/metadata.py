"""The control tables: what to ingest, what to build, and what has been ingested.

source_config and pipeline_object_list are YAML files in config/, so changing them is a
reviewed, deployable change. ingestion_state is written by ingest.py. All three are also
published as Delta tables (publish_control_tables.py) so they can be queried with SQL.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

SOURCE_TYPES = {"http_directory", "rest_api"}
HEADER_POLICIES = {"contact_user_agent", "default"}
LAYERS = ("bronze", "silver", "gold")
RULE_ACTIONS = ("warn", "drop", "fail")

# Delta schemas of the control tables.
SOURCE_CONFIG_SCHEMA = (
    "source_name string, source_type string, base_url string, target_subdir string, "
    "file_name string, active_flag boolean, request_headers_policy string"
)
INGESTION_STATE_SCHEMA = (
    "source_name string, file_name string, remote_url string, etag string, "
    "last_modified string, content_sha256 string, file_size_bytes bigint, status string, "
    "last_ingested_at string, volume_path string"
)
PIPELINE_OBJECT_SCHEMA = (
    "object_name string, layer string, source_ref string, target_table string, "
    "primary_keys array<string>, quality_rules string, options string, active_flag boolean"
)


@dataclass(frozen=True)
class Source:
    source_name: str
    source_type: str
    base_url: str
    target_subdir: str
    active_flag: bool
    request_headers_policy: str
    file_name: str | None = None

    def __post_init__(self):
        if self.source_type not in SOURCE_TYPES:
            raise ValueError(f"{self.source_name}: unknown source_type {self.source_type!r}")
        if self.request_headers_policy not in HEADER_POLICIES:
            raise ValueError(
                f"{self.source_name}: unknown request_headers_policy "
                f"{self.request_headers_policy!r}"
            )
        if self.source_type == "rest_api" and not self.file_name:
            raise ValueError(f"{self.source_name}: rest_api sources need a file_name")
        if self.source_type == "http_directory" and not self.base_url.endswith("/"):
            raise ValueError(f"{self.source_name}: a directory base_url must end with /")


@dataclass(frozen=True)
class PipelineObject:
    object_name: str
    layer: str
    source_ref: str
    target_table: str
    primary_keys: list[str]
    active_flag: bool
    quality_rules: dict[str, dict[str, str]] = field(default_factory=dict)
    options: dict = field(default_factory=dict)

    def __post_init__(self):
        if self.layer not in LAYERS:
            raise ValueError(f"{self.object_name}: unknown layer {self.layer!r}")
        unknown = set(self.quality_rules) - set(RULE_ACTIONS)
        if unknown:
            raise ValueError(f"{self.object_name}: unknown rule actions {sorted(unknown)}")

    def rules(self, action: str) -> dict[str, str]:
        return self.quality_rules.get(action, {})


def _unique(items: list, attribute: str) -> list:
    names = [getattr(item, attribute) for item in items]
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise ValueError(f"duplicate {attribute}: {duplicates}")
    return items


def load_sources(config_dir: str | Path) -> list[Source]:
    document = yaml.safe_load((Path(config_dir) / "source_config.yml").read_text())
    return _unique([Source(**row) for row in document["sources"]], "source_name")


def load_objects(config_dir: str | Path, layer: str | None = None) -> list[PipelineObject]:
    """Active pipeline objects, optionally for one layer."""
    document = yaml.safe_load((Path(config_dir) / "pipeline_object_list.yml").read_text())
    objects = _unique([PipelineObject(**row) for row in document["objects"]], "object_name")
    return [o for o in objects if o.active_flag and layer in (None, o.layer)]


def source_rows(config_dir: str | Path) -> list[tuple]:
    return [
        (
            s.source_name,
            s.source_type,
            s.base_url,
            s.target_subdir,
            s.file_name,
            s.active_flag,
            s.request_headers_policy,
        )
        for s in load_sources(config_dir)
    ]


def object_rows(config_dir: str | Path) -> list[tuple]:
    return [
        (
            o.object_name,
            o.layer,
            o.source_ref,
            o.target_table,
            o.primary_keys,
            json.dumps(o.quality_rules),
            json.dumps(o.options),
            o.active_flag,
        )
        for o in load_objects(config_dir)
    ]
