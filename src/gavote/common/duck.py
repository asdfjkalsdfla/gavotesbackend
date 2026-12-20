"""Shared DuckDB connection and summary export helpers."""

from __future__ import annotations

import json
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb


def connect_duckdb(
    database: str = ":memory:",
    *,
    memory_limit: str | None = None,
    threads: int | None = None,
) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database)
    if memory_limit:
        con.execute(f"SET memory_limit = '{memory_limit}';")
    if threads is not None:
        con.execute(f"SET threads = {int(threads)};")
    return con


def format_level_name(level: Sequence[str]) -> str:
    if len(level) > 0:
        return "_".join(level).replace(" ", "-").lower()
    return "statewide"


def write_json_array(records: list[dict[str, Any]], out_path: str | Path) -> Path:
    """Write a JSON array directly to out_path (removing any legacy Spark part-file directory)."""
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.is_dir():
        shutil.rmtree(target)
    with open(target, "w", encoding="utf-8") as f:
        json.dump(records, f, separators=(",", ":"))
    return target
